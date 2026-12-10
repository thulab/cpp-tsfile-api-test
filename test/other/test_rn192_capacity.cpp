/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// TsFile-192: a TsBlock capacity smaller than one row must return
// E_INVALID_ARG instead of hanging or returning an empty result; a capacity
// large enough must return every row with exact values. The matrix covers
// row/batch modes, serial/parallel reads, 1/3/100 columns, six value types,
// sparse columns, time/offset/field filters and misuse cases.
//
// Large-scale (100M value) probes from the reverification stay out of the
// automated suite; this file keeps the functional boundary matrix only.

#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <filesystem>
#include <functional>
#include <string>
#include <vector>

#include "common/config/config.h"
#include "common/global.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "common/tsblock/tsblock.h"
#include "file/local_random_access_read_file.h"
#include "file/write_file.h"
#include "reader/filter/time_operator.h"
#include "reader/result_set.h"
#include "reader/tsfile_reader.h"
#include "reader/table_result_set.h"
#include "table_query_test_support.h"
#include "writer/tsfile_table_writer.h"
#include "writer/tsfile_writer.h"

using namespace storage;  // NOLINT
using namespace common;   // NOLINT

namespace {

const std::string kDir = "/tmp/tsfile192";
const std::string kTable = "capt";
constexpr int kRows = 96;
constexpr int kBase = 1000000;

int64_t FieldValue(int index, int row) {
    if (index == 0) {
        return row;
    }
    if (index == 1) {
        return row * 10 + 1;
    }
    return -row;
}

std::string StringFieldValue(int index, int row) {
    return "value_" + std::to_string(row) + "_" + std::to_string(index);
}

int WriteIntTable(const std::string& path, int fields) {
    std::filesystem::remove(path);
    std::vector<ColumnSchema> cols;
    cols.emplace_back("tag", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::TAG);
    for (int i = 0; i < fields; ++i) {
        cols.emplace_back("v" + std::to_string(i), INT64, UNCOMPRESSED, PLAIN,
                          ColumnCategory::FIELD);
    }
    TableSchema schema(kTable, cols);
    WriteFile file;
    if (file.create(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0666) != E_OK) {
        return -1;
    }
    TsFileTableWriter writer(&file, &schema);
    Tablet tablet(kTable, schema.get_measurement_names(),
                  schema.get_data_types(), schema.get_column_categories(),
                  kRows);
    for (int r = 0; r < kRows; ++r) {
        tablet.add_timestamp(r, kBase + r);
        tablet.add_value(r, 0, "d0");
        for (int i = 0; i < fields; ++i) {
            tablet.add_value(r, 1 + i, FieldValue(i, r));
        }
    }
    const int ret = writer.write_table(tablet);
    const int close_ret = writer.close();
    return ret == E_OK && close_ret == E_OK ? 0 : -2;
}

int WriteStringTable(const std::string& path) {
    std::filesystem::remove(path);
    std::vector<ColumnSchema> cols;
    cols.emplace_back("tag", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::TAG);
    cols.emplace_back("v0", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD);
    TableSchema schema(kTable, cols);
    WriteFile file;
    if (file.create(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0666) != E_OK) {
        return -1;
    }
    TsFileTableWriter writer(&file, &schema);
    Tablet tablet(kTable, schema.get_measurement_names(),
                  schema.get_data_types(), schema.get_column_categories(),
                  kRows);
    for (int r = 0; r < kRows; ++r) {
        tablet.add_timestamp(r, kBase + r);
        tablet.add_value(r, 0, "d0");
        const std::string value = StringFieldValue(0, r);
        tablet.add_value(r, 1, value.c_str());
    }
    const int ret = writer.write_table(tablet);
    const int close_ret = writer.close();
    return ret == E_OK && close_ret == E_OK ? 0 : -2;
}

struct Outcome {
    int query_ret = 999;
    int first_next = 999;
    int last_ret = 999;
    int rows = 0;
    int mismatches = 0;
};

void Configure(uint32_t cap, bool parallel) {
    g_config_value_.tsblock_max_memory_ = cap;
    g_config_value_.parallel_read_enabled_ = parallel;
}

Outcome RunRow(const std::string& path, const std::vector<std::string>& columns,
               uint32_t cap, bool parallel, int offset, int limit,
               Filter* time_filter, Expression* field_filter,
               const std::function<void(int, ResultSet*, int*)>& check) {
    Outcome out;
    Configure(cap, parallel);
    LocalRandomAccessReadFile file;
    if (file.open(path) != E_OK) {
        return out;
    }
    probecompat::TableQueryExecutorCompat executor(&file, -1);
    ResultSet* rs = nullptr;
    out.query_ret = executor.query(kTable, columns, time_filter, nullptr,
                                   field_filter, offset, limit, rs);
    if (out.query_ret != E_OK || rs == nullptr) {
        return out;
    }
    bool has_next = false;
    int ret = rs->next(has_next);
    out.first_next = ret;
    while (ret == E_OK && has_next) {
        check(out.rows, rs, &out.mismatches);
        ++out.rows;
        ret = rs->next(has_next);
    }
    out.last_ret = ret;
    executor.destroy_query_data_set(rs);
    return out;
}

Outcome RunBatch(const std::string& path,
                 const std::vector<std::string>& columns, uint32_t cap,
                 bool parallel, int batch_size,
                 const std::function<void(int, RowIterator&, int*)>& check) {
    Outcome out;
    Configure(cap, parallel);
    LocalRandomAccessReadFile file;
    if (file.open(path) != E_OK) {
        return out;
    }
    probecompat::TableQueryExecutorCompat executor(&file, batch_size);
    ResultSet* rs = nullptr;
    out.query_ret = executor.query(kTable, columns, nullptr, nullptr, nullptr,
                                   0, -1, rs);
    if (out.query_ret != E_OK || rs == nullptr) {
        return out;
    }
    bool has_next = false;
    int ret = rs->next(has_next);
    out.first_next = ret;
    while (ret == E_OK && has_next) {
        bool has_block = false;
        ret = rs->next(has_block);
        if (ret != E_OK || !has_block) {
            break;
        }
        TsBlock* block = nullptr;
        ret = rs->get_next_tsblock(block);
        if (ret != E_OK || block == nullptr) {
            break;
        }
        RowIterator iter(block);
        while (iter.has_next()) {
            check(out.rows, iter, &out.mismatches);
            ++out.rows;
            iter.next();
        }
    }
    out.last_ret = ret;
    executor.destroy_query_data_set(rs);
    return out;
}

void CheckIntRow(int index, int fields,
                 const std::function<int64_t(int, int)>& expected,
                 ResultSet* rs, int* mismatches) {
    if (rs->is_null(1) || rs->get_int64_at(1) != kBase + index) {
        ++*mismatches;
    }
    for (int i = 0; i < fields; ++i) {
        const uint32_t column = static_cast<uint32_t>(3 + i);
        if (rs->is_null(column) || rs->get_int64_at(column) != expected(i, index)) {
            ++*mismatches;
        }
    }
}

bool PassError(const Outcome& out) {
    if (out.query_ret == E_INVALID_ARG && out.rows == 0) {
        return true;
    }
    return out.query_ret == E_OK && out.first_next == E_INVALID_ARG &&
           out.rows == 0;
}

bool PassRows(const Outcome& out) {
    return out.query_ret == E_OK && out.rows == kRows && out.mismatches == 0 &&
           out.last_ret == E_OK;
}

std::vector<std::string> IntColumns(int fields) {
    std::vector<std::string> columns{"tag"};
    for (int i = 0; i < fields; ++i) {
        columns.push_back("v" + std::to_string(i));
    }
    return columns;
}

class Rn192CapacityTest : public ::testing::Test {
   protected:
    void SetUp() override {
        libtsfile_init();
        std::filesystem::remove_all(kDir);
        std::filesystem::create_directories(kDir);
        saved_config_ = g_config_value_;
    }

    void TearDown() override {
        g_config_value_ = saved_config_;
        std::filesystem::remove_all(kDir);
        libtsfile_destroy();
    }

    ConfigValue saved_config_;
};

}  // namespace

TEST_F(Rn192CapacityTest, CapacityBelowOneRowFailsWithoutHang) {
    const std::string path = kDir + "/i64.tsfile";
    ASSERT_EQ(0, WriteIntTable(path, 1));
    auto check = [](int index, ResultSet* rs, int* mismatches) {
        CheckIntRow(index, 1, FieldValue, rs, mismatches);
    };
    for (uint32_t cap : {0u, 1u, 8u, 15u}) {
        Outcome out = RunRow(path, IntColumns(1), cap, false, 0, -1, nullptr,
                             nullptr, check);
        EXPECT_TRUE(PassError(out)) << "cap=" << cap
                                    << " query_ret=" << out.query_ret
                                    << " first_next=" << out.first_next
                                    << " rows=" << out.rows;
    }
}

TEST_F(Rn192CapacityTest, CapacityAtOrAboveRowWidthReturnsAllRows) {
    const std::string path = kDir + "/i64.tsfile";
    ASSERT_EQ(0, WriteIntTable(path, 1));
    auto check = [](int index, ResultSet* rs, int* mismatches) {
        CheckIntRow(index, 1, FieldValue, rs, mismatches);
    };
    for (uint32_t cap : {16u, 24u, 64u, 128u, 2064u}) {
        Outcome out = RunRow(path, IntColumns(1), cap, false, 0, -1, nullptr,
                             nullptr, check);
        EXPECT_TRUE(PassRows(out)) << "cap=" << cap << " rows=" << out.rows
                                   << " mismatches=" << out.mismatches;
    }
}

TEST_F(Rn192CapacityTest, StringFieldAcrossCapacities) {
    const std::string path = kDir + "/str.tsfile";
    ASSERT_EQ(0, WriteStringTable(path));
    for (uint32_t cap : {64u, 128u}) {
        Outcome out = RunRow(
            path, {"tag", "v0"}, cap, false, 0, -1, nullptr, nullptr,
            [](int index, ResultSet* rs, int* mismatches) {
                if (rs->is_null(1) || rs->get_int64_at(1) != kBase + index) {
                    ++*mismatches;
                }
                RowRecord* record = rs->get_row_record();
                Field* field = record ? record->get_field(2) : nullptr;
                common::String* value =
                    field ? field->get_string_value() : nullptr;
                const std::string expected = StringFieldValue(0, index);
                if (value == nullptr || value->len_ != expected.size() ||
                    std::memcmp(value->buf_, expected.data(),
                                expected.size()) != 0) {
                    ++*mismatches;
                }
            });
        EXPECT_TRUE(PassRows(out)) << "cap=" << cap << " rows=" << out.rows
                                   << " mismatches=" << out.mismatches;
    }
}

TEST_F(Rn192CapacityTest, MultiFieldAcrossCapacities) {
    const std::string path = kDir + "/multi.tsfile";
    ASSERT_EQ(0, WriteIntTable(path, 3));
    auto check = [](int index, ResultSet* rs, int* mismatches) {
        CheckIntRow(index, 3, FieldValue, rs, mismatches);
    };
    for (uint32_t cap : {64u, 128u, 2064u}) {
        Outcome out = RunRow(path, IntColumns(3), cap, false, 0, -1, nullptr,
                             nullptr, check);
        EXPECT_TRUE(PassRows(out)) << "cap=" << cap << " rows=" << out.rows
                                   << " mismatches=" << out.mismatches;
    }
}

TEST_F(Rn192CapacityTest, WideTableSmallCapacityFails) {
    const std::string path = kDir + "/wide.tsfile";
    ASSERT_EQ(0, WriteIntTable(path, 100));
    auto check = [](int index, ResultSet* rs, int* mismatches) {
        CheckIntRow(index, 100, FieldValue, rs, mismatches);
    };
    for (uint32_t cap : {8u, 16u}) {
        Outcome out = RunRow(path, IntColumns(100), cap, false, 0, -1, nullptr,
                             nullptr, check);
        EXPECT_TRUE(PassError(out)) << "cap=" << cap
                                    << " query_ret=" << out.query_ret
                                    << " first_next=" << out.first_next
                                    << " rows=" << out.rows;
    }
}

TEST_F(Rn192CapacityTest, RowAndBatchModesMatch) {
    const std::string path = kDir + "/i64.tsfile";
    ASSERT_EQ(0, WriteIntTable(path, 1));
    for (bool parallel : {false, true}) {
        for (int batch : {1, 4}) {
            Outcome out = RunBatch(
                path, IntColumns(1), 128, parallel, batch,
                [](int index, RowIterator& iter, int* mismatches) {
                    int64_t timestamp = 0;
                    bool timestamp_null = false;
                    uint32_t timestamp_length = 0;
                    char* data =
                        iter.read(0, &timestamp_length, &timestamp_null);
                    if (timestamp_null || data == nullptr ||
                        timestamp_length != sizeof(int64_t)) {
                        ++*mismatches;
                    } else {
                        std::memcpy(&timestamp, data, sizeof(timestamp));
                        if (timestamp != kBase + index) {
                            ++*mismatches;
                        }
                    }
                    int64_t value = 0;
                    bool value_null = false;
                    uint32_t length = 0;
                    data = iter.read(2, &length, &value_null);
                    if (value_null || data == nullptr ||
                        length != sizeof(int64_t)) {
                        ++*mismatches;
                    } else {
                        std::memcpy(&value, data, sizeof(value));
                        if (value != FieldValue(0, index)) {
                            ++*mismatches;
                        }
                    }
                });
            EXPECT_TRUE(PassRows(out)) << "parallel=" << parallel
                                       << " batch=" << batch
                                       << " rows=" << out.rows
                                       << " mismatches=" << out.mismatches;
        }
    }
}

TEST_F(Rn192CapacityTest, ValueTypesWithSmallAndLargeCapacity) {
    const std::string path = kDir + "/types.tsfile";
    {
        std::vector<ColumnSchema> cols;
        cols.emplace_back("tag", STRING, UNCOMPRESSED, PLAIN,
                          ColumnCategory::TAG);
        cols.emplace_back("i32", INT32, UNCOMPRESSED, PLAIN,
                          ColumnCategory::FIELD);
        cols.emplace_back("i64", INT64, UNCOMPRESSED, PLAIN,
                          ColumnCategory::FIELD);
        cols.emplace_back("f32", FLOAT, UNCOMPRESSED, PLAIN,
                          ColumnCategory::FIELD);
        cols.emplace_back("f64", DOUBLE, UNCOMPRESSED, PLAIN,
                          ColumnCategory::FIELD);
        cols.emplace_back("flag", BOOLEAN, UNCOMPRESSED, PLAIN,
                          ColumnCategory::FIELD);
        cols.emplace_back("label", TEXT, UNCOMPRESSED, PLAIN,
                          ColumnCategory::FIELD);
        TableSchema schema(kTable, cols);
        WriteFile file;
        ASSERT_EQ(E_OK,
                  file.create(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0666));
        TsFileTableWriter writer(&file, &schema);
        Tablet tablet(kTable, schema.get_measurement_names(),
                      schema.get_data_types(), schema.get_column_categories(),
                      kRows);
        for (int r = 0; r < kRows; ++r) {
            tablet.add_timestamp(r, kBase + r);
            tablet.add_value(r, 0, "d0");
            tablet.add_value(r, 1, static_cast<int32_t>(r * 3 - 100));
            tablet.add_value(r, 2, static_cast<int64_t>(r) * 7 - 1000);
            tablet.add_value(r, 3, static_cast<float>(r % 200) * 0.25f - 25.0f);
            tablet.add_value(r, 4, static_cast<double>(r % 200) * 0.5 - 50.0);
            tablet.add_value(r, 5, (r % 2) == 0);
            const std::string label = "text_" + std::to_string(r);
            tablet.add_value(r, 6, label.c_str());
        }
        ASSERT_EQ(E_OK, writer.write_table(tablet));
        ASSERT_EQ(E_OK, writer.close());
    }
    const std::vector<std::string> columns = {"tag",  "i32",   "i64", "f32",
                                              "f64", "flag", "label"};
    Outcome small = RunRow(path, columns, 8, false, 0, -1, nullptr, nullptr,
                           [](int, ResultSet*, int*) {});
    EXPECT_TRUE(PassError(small));

    Outcome large = RunRow(
        path, columns, 1024, false, 0, -1, nullptr, nullptr,
        [](int index, ResultSet* rs, int* mismatches) {
            if (rs->is_null(1) || rs->get_int64_at(1) != kBase + index) {
                ++*mismatches;
            }
            if (rs->is_null(3) || rs->get_int32_at(3) != index * 3 - 100) {
                ++*mismatches;
            }
            if (rs->is_null(4) || rs->get_int64_at(4) != index * 7 - 1000) {
                ++*mismatches;
            }
            if (rs->is_null(5) ||
                rs->get_float_at(5) != static_cast<float>(index % 200) * 0.25f -
                                           25.0f) {
                ++*mismatches;
            }
            if (rs->is_null(6) ||
                rs->get_double_at(6) !=
                    static_cast<double>(index % 200) * 0.5 - 50.0) {
                ++*mismatches;
            }
            if (rs->is_null(7) || rs->get_bool_at(7) != ((index % 2) == 0)) {
                ++*mismatches;
            }
            RowRecord* record = rs->get_row_record();
            Field* field = record ? record->get_field(7) : nullptr;
            common::String* value = field ? field->get_string_value() : nullptr;
            const std::string expected = "text_" + std::to_string(index);
            if (value == nullptr || value->len_ != expected.size() ||
                std::memcmp(value->buf_, expected.data(), expected.size()) !=
                    0) {
                ++*mismatches;
            }
        });
    EXPECT_TRUE(PassRows(large)) << "rows=" << large.rows
                                 << " mismatches=" << large.mismatches;
}

TEST_F(Rn192CapacityTest, SparseColumnsReturnNulls) {
    const std::string path = kDir + "/sparse.tsfile";
    {
        std::vector<ColumnSchema> cols;
        for (int t = 0; t < 10; ++t) {
            cols.emplace_back("tag" + std::to_string(t), STRING, UNCOMPRESSED,
                              PLAIN, ColumnCategory::TAG);
        }
        for (int f = 0; f < 100; ++f) {
            cols.emplace_back("f" + std::to_string(f), INT64, UNCOMPRESSED,
                              PLAIN, ColumnCategory::FIELD);
        }
        TableSchema schema(kTable, cols);
        WriteFile file;
        ASSERT_EQ(E_OK,
                  file.create(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0666));
        TsFileTableWriter writer(&file, &schema);
        // Device A: all 100 fields.
        {
            Tablet tablet(kTable, schema.get_measurement_names(),
                          schema.get_data_types(), schema.get_column_categories(),
                          50);
            for (int r = 0; r < 50; ++r) {
                tablet.add_timestamp(r, kBase + r);
                for (int t = 0; t < 10; ++t) {
                    tablet.add_value(r, t, "devA");
                }
                for (int f = 0; f < 100; ++f) {
                    tablet.add_value(r, 10 + f, static_cast<int64_t>(r + f));
                }
            }
            ASSERT_EQ(E_OK, writer.write_table(tablet));
        }
        // Device B: only the first 50 fields; f50..f99 are absent.
        {
            const std::vector<std::string> all_names =
                schema.get_measurement_names();
            const std::vector<TSDataType> all_types = schema.get_data_types();
            const std::vector<ColumnCategory> all_cats =
                schema.get_column_categories();
            std::vector<std::string> names(all_names.begin(),
                                           all_names.begin() + 60);
            std::vector<TSDataType> types(all_types.begin(),
                                          all_types.begin() + 60);
            std::vector<ColumnCategory> cats(all_cats.begin(),
                                             all_cats.begin() + 60);
            Tablet tablet(kTable, names, types, cats, 50);
            for (int r = 0; r < 50; ++r) {
                tablet.add_timestamp(r, kBase + 1000 + r);
                for (int t = 0; t < 10; ++t) {
                    tablet.add_value(r, t, "devB");
                }
                for (int f = 0; f < 50; ++f) {
                    tablet.add_value(r, 10 + f, static_cast<int64_t>(r + f));
                }
            }
            ASSERT_EQ(E_OK, writer.write_table(tablet));
        }
        ASSERT_EQ(E_OK, writer.close());
    }
    std::vector<std::string> columns;
    for (int t = 0; t < 10; ++t) {
        columns.push_back("tag" + std::to_string(t));
    }
    for (int f = 0; f < 100; ++f) {
        columns.push_back("f" + std::to_string(f));
    }
    Outcome out = RunRow(
        path, columns, 1024, false, 0, -1, nullptr, nullptr,
        [](int index, ResultSet* rs, int* mismatches) {
            RowRecord* record = rs->get_row_record();
            Field* tag = record ? record->get_field(1) : nullptr;
            common::String* value = tag ? tag->get_string_value() : nullptr;
            const bool dev_b =
                value != nullptr && value->len_ == 4 &&
                std::memcmp(value->buf_, "devB", 4) == 0;
            const int row = index % 50;
            for (int f = 0; f < 100; ++f) {
                const uint32_t column = static_cast<uint32_t>(12 + f);
                const bool expect_null = dev_b && f >= 50;
                if (expect_null) {
                    if (!rs->is_null(column)) {
                        ++*mismatches;
                    }
                } else if (rs->is_null(column) ||
                           rs->get_int64_at(column) != row + f) {
                    ++*mismatches;
                }
            }
        });
    EXPECT_EQ(E_OK, out.query_ret);
    EXPECT_EQ(100, out.rows);
    EXPECT_EQ(0, out.mismatches);
    EXPECT_EQ(E_OK, out.last_ret);
}

TEST_F(Rn192CapacityTest, FiltersWithSufficientCapacity) {
    const std::string path = kDir + "/multi.tsfile";
    ASSERT_EQ(0, WriteIntTable(path, 3));
    auto count_check = [](int, ResultSet*, int*) {};

    Outcome between = RunRow(path, IntColumns(3), 1024, true, 0, -1,
                             new TimeBetween(kBase + 10, kBase + 80, false),
                             nullptr, count_check);
    EXPECT_EQ(E_OK, between.query_ret);
    EXPECT_EQ(71, between.rows);

    Outcome in = RunRow(path, IntColumns(3), 1024, true, 0, -1,
                        new TimeIn({kBase + 5, kBase + 50, kBase + 99}, false),
                        nullptr, count_check);
    EXPECT_EQ(E_OK, in.query_ret);
    EXPECT_EQ(2, in.rows);

    Outcome offset = RunRow(path, IntColumns(3), 1024, true, 10, 30, nullptr,
                            nullptr, count_check);
    EXPECT_EQ(E_OK, offset.query_ret);
    EXPECT_EQ(30, offset.rows);

    Expression* field_filter =
        Expression::compare("v0", Expression::CompareOp::GE,
                            Expression::Literal::int64(50))
            .release();
    Outcome filtered = RunRow(path, IntColumns(3), 1024, true, 0, -1, nullptr,
                              field_filter, count_check);
    EXPECT_EQ(E_OK, filtered.query_ret);
    EXPECT_EQ(46, filtered.rows);
}

TEST_F(Rn192CapacityTest, MisuseMatrix) {
    const std::string table_path = kDir + "/multi.tsfile";
    ASSERT_EQ(0, WriteIntTable(table_path, 3));

    // Nonexistent table.
    {
        LocalRandomAccessReadFile file;
        ASSERT_EQ(E_OK, file.open(table_path));
        probecompat::TableQueryExecutorCompat executor(&file, -1);
        ResultSet* rs = nullptr;
        EXPECT_NE(E_OK, executor.query("no_such_table", {"tag", "v0"}, nullptr,
                                       nullptr, nullptr, 0, -1, rs));
        if (rs != nullptr) {
            executor.destroy_query_data_set(rs);
        }
    }
    // Nonexistent column: error or an explicit, defined empty result.
    {
        LocalRandomAccessReadFile file;
        ASSERT_EQ(E_OK, file.open(table_path));
        probecompat::TableQueryExecutorCompat executor(&file, -1);
        ResultSet* rs = nullptr;
        int ret = executor.query("capt", {"tag", "no_such_col"}, nullptr,
                                 nullptr, nullptr, 0, -1, rs);
        int rows = 0;
        if (ret == E_OK && rs != nullptr) {
            bool has_next = false;
            while (rs->next(has_next) == E_OK && has_next) {
                ++rows;
            }
            executor.destroy_query_data_set(rs);
        }
        EXPECT_TRUE(ret != E_OK || rows == 0);
    }
    // Nonexistent device in a tree query must return an empty result.
    {
        const std::string tree_path = kDir + "/tree.tsfile";
        TsFileWriter writer;
        ASSERT_EQ(E_OK, writer.open(tree_path.c_str()));
        std::vector<MeasurementSchema*> schemas;
        schemas.push_back(new MeasurementSchema("s0", INT64, PLAIN, UNCOMPRESSED));
        ASSERT_EQ(E_OK, writer.register_timeseries("root.d0", schemas));
        Tablet tablet("root.d0", {"s0"}, {INT64}, {ColumnCategory::FIELD}, 1);
        tablet.add_timestamp(0, kBase);
        tablet.add_value(0, 0, static_cast<int64_t>(1));
        ASSERT_EQ(E_OK, writer.write_tablet(tablet));
        ASSERT_EQ(E_OK, writer.close());

        TsFileReader reader;
        ASSERT_EQ(E_OK, reader.open(tree_path.c_str()));
        std::vector<std::string> paths{"root.no_such_device.s0"};
        ResultSet* rs = nullptr;
        int ret = reader.query(paths, 0, INT64_MAX, rs);
        int rows = 0;
        if (ret == E_OK && rs != nullptr) {
            bool has_next = false;
            while (rs->next(has_next) == E_OK && has_next) {
                ++rows;
            }
            reader.destroy_query_data_set(rs);
        }
        EXPECT_TRUE(ret != E_OK || rows == 0);
        reader.close();
    }
    // Duplicate aligned registration and unregistered-device writes fail.
    {
        const std::string path = kDir + "/reg.tsfile";
        TsFileWriter writer;
        ASSERT_EQ(E_OK, writer.open(path.c_str()));
        std::vector<MeasurementSchema*> first;
        first.push_back(new MeasurementSchema("s0", INT64, PLAIN, UNCOMPRESSED));
        ASSERT_EQ(E_OK, writer.register_aligned_timeseries("root.a", first));
        std::vector<MeasurementSchema*> second;
        second.push_back(new MeasurementSchema("s1", INT64, PLAIN, UNCOMPRESSED));
        EXPECT_NE(E_OK, writer.register_aligned_timeseries("root.a", second));
        writer.close();
    }
    {
        const std::string path = kDir + "/unreg.tsfile";
        TsFileWriter writer;
        ASSERT_EQ(E_OK, writer.open(path.c_str()));
        Tablet tablet("root.unregistered", {"s0"}, {INT64},
                      {ColumnCategory::FIELD}, 2);
        tablet.add_timestamp(0, kBase);
        tablet.add_value(0, 0, static_cast<int64_t>(1));
        tablet.add_timestamp(1, kBase + 1);
        tablet.add_value(1, 0, static_cast<int64_t>(2));
        EXPECT_NE(E_OK, writer.write_tablet(tablet));
        writer.close();
    }
    // UINT32_MAX capacity is a defined degradation, not a hang.
    {
        Outcome out = RunRow(table_path, IntColumns(3), 4294967295u, false, 0,
                             -1, nullptr, nullptr,
                             [](int index, ResultSet* rs, int* mismatches) {
                                 CheckIntRow(index, 3, FieldValue, rs, mismatches);
                             });
        EXPECT_TRUE(PassRows(out)) << "rows=" << out.rows;
    }
}
