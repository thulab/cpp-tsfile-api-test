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

// TsFile-191 / TsFile-207: aligned table time filters must not drop rows after
// fully filtered pages. Covers TimeIn, TimeBetween and NOT BETWEEN/NOT IN with
// page sizes 1/2/3/4/5/7 over a 3-device x 21-row x 3-chunk fixture.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

#include "common/config/config.h"
#include "common/global.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "file/local_random_access_read_file.h"
#include "file/write_file.h"
#include "reader/filter/time_filter.h"
#include "reader/filter/time_operator.h"
#include "reader/result_set.h"
#include "reader/table_result_set.h"
#include "table_query_test_support.h"
#include "writer/tsfile_table_writer.h"

using namespace storage;  // NOLINT
using namespace common;   // NOLINT

namespace {

constexpr int64_t kBase = 2000;
constexpr int kDevices = 3;
constexpr int kRowsPerChunk = 7;
constexpr int kChunks = 3;

std::string Dir() { return "/tmp/tsfile191"; }

int Build(const std::string& path, int page_rows) {
    std::filesystem::remove(path);
    WriteFile file;
    if (file.create(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0666) != E_OK) {
        return -1;
    }
    std::vector<ColumnSchema> cols;
    cols.emplace_back("id", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::TAG);
    cols.emplace_back("v", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD);
    cols.emplace_back("w", INT64, UNCOMPRESSED, PLAIN, ColumnCategory::FIELD);
    TableSchema schema("t", cols);
    ConfigValue saved = g_config_value_;
    g_config_value_.page_writer_max_point_num_ = page_rows;
    TsFileTableWriter writer(&file, &schema);
    for (int chunk = 0; chunk < kChunks; ++chunk) {
        Tablet tab("t", schema.get_measurement_names(), schema.get_data_types(),
                   schema.get_column_categories(), kDevices * kRowsPerChunk);
        for (int dev = 0; dev < kDevices; ++dev) {
            for (int row = 0; row < kRowsPerChunk; ++row) {
                const int index = dev * kRowsPerChunk + row;
                const int t = chunk * kRowsPerChunk + row;
                tab.add_timestamp(index, kBase + t);
                tab.add_value(index, "id", std::string("d" + std::to_string(dev)));
                if (dev != 1) {
                    tab.add_value(index, "v", static_cast<int64_t>(dev * 1000 + t));
                }
                if (t % 4 != 0) {
                    tab.add_value(index, "w", static_cast<int64_t>(dev * 100 + t));
                }
            }
        }
        if (writer.write_table(tab) != E_OK) {
            return -2;
        }
        if (writer.flush() != E_OK) {
            return -2;
        }
    }
    if (writer.close() != E_OK) {
        return -3;
    }
    g_config_value_ = saved;
    return 0;
}

struct QueryOutcome {
    int ret = -1;
    std::vector<int64_t> times;
};

QueryOutcome QueryTimes(const std::string& path, Filter* time, int block_size,
                        bool parallel_enabled = false) {
    QueryOutcome out;
    ConfigValue saved = g_config_value_;
    g_config_value_.parallel_read_enabled_ = parallel_enabled;
    LocalRandomAccessReadFile file;
    if (file.open(path) != E_OK) {
        g_config_value_ = saved;
        return out;
    }
    probecompat::TableQueryExecutorCompat executor(&file, block_size);
    ResultSet* rs = nullptr;
    out.ret = executor.query("t", {"id", "v", "w"}, time, nullptr, nullptr, 0,
                             -1, rs);
    if (out.ret != E_OK || rs == nullptr) {
        g_config_value_ = saved;
        return out;
    }
    bool has_next = false;
    while ((out.ret = rs->next(has_next)) == E_OK && has_next) {
        out.times.push_back(rs->get_int64_at(1));
        if (out.times.size() > 100000) {
            break;
        }
    }
    executor.destroy_query_data_set(rs);
    std::sort(out.times.begin(), out.times.end());
    g_config_value_ = saved;
    return out;
}

std::vector<int64_t> ExpectedTimes(const std::vector<int>& hits,
                                   int devices = kDevices) {
    std::vector<int64_t> times;
    for (int t : hits) {
        for (int d = 0; d < devices; ++d) {
            times.push_back(kBase + t);
        }
    }
    std::sort(times.begin(), times.end());
    return times;
}

std::vector<int> RowsOutside(int low, int high) {
    std::vector<int> rows;
    for (int t = 0; t < kChunks * kRowsPerChunk; ++t) {
        if (t < low || t > high) {
            rows.push_back(t);
        }
    }
    return rows;
}

class Rn191Test : public ::testing::Test {
   protected:
    void SetUp() override {
        libtsfile_init();
        std::filesystem::remove_all(Dir());
        std::filesystem::create_directories(Dir());
        ASSERT_EQ(0, Build(Dir() + "/p5.tsfile", 5));
        ASSERT_EQ(0, Build(Dir() + "/p1.tsfile", 1));
    }

    void TearDown() override {
        std::filesystem::remove_all(Dir());
        libtsfile_destroy();
    }
};

}  // namespace

TEST_F(Rn191Test, NoFilterReturnsAllRows) {
    QueryOutcome out = QueryTimes(Dir() + "/p5.tsfile", nullptr, 0);
    EXPECT_EQ(E_OK, out.ret);
    EXPECT_EQ(63u, out.times.size());
}

TEST_F(Rn191Test, TimeInSparseAcrossFullyFilteredPages) {
    std::vector<int64_t> values = {kBase + 0,  kBase + 2,  kBase + 3,
                                   kBase + 6,  kBase + 7,  kBase + 10,
                                   kBase + 13, kBase + 19, kBase + 20};
    QueryOutcome out =
        QueryTimes(Dir() + "/p5.tsfile", TimeFilter::in(values, false), 0);
    EXPECT_EQ(E_OK, out.ret);
    EXPECT_EQ(ExpectedTimes({0, 2, 3, 6, 7, 10, 13, 19, 20}), out.times);
}

TEST_F(Rn191Test, SerialAndParallelResultsAreConsistent) {
    std::vector<int64_t> values = {kBase + 0,  kBase + 6,  kBase + 7,
                                   kBase + 13, kBase + 19, kBase + 20};
    std::vector<int64_t> serial_values = values;
    std::vector<int64_t> parallel_values = values;
    QueryOutcome serial = QueryTimes(
        Dir() + "/p5.tsfile", TimeFilter::in(serial_values, false), 0, false);
    QueryOutcome parallel = QueryTimes(
        Dir() + "/p5.tsfile", TimeFilter::in(parallel_values, false), 0, true);
    EXPECT_EQ(E_OK, serial.ret);
    EXPECT_EQ(E_OK, parallel.ret);
    EXPECT_EQ(serial.times, parallel.times);
    EXPECT_FALSE(serial.times.empty());
}

TEST_F(Rn191Test, TimeInLastChunkOnly) {
    std::vector<int64_t> values = {kBase + 19, kBase + 20};
    QueryOutcome out =
        QueryTimes(Dir() + "/p5.tsfile", TimeFilter::in(values, false), 0);
    EXPECT_EQ(E_OK, out.ret);
    EXPECT_EQ(ExpectedTimes({19, 20}), out.times);
}

TEST_F(Rn191Test, TimeInFirstRowOnly) {
    std::vector<int64_t> values = {kBase + 0};
    QueryOutcome out =
        QueryTimes(Dir() + "/p5.tsfile", TimeFilter::in(values, false), 0);
    EXPECT_EQ(E_OK, out.ret);
    EXPECT_EQ(ExpectedTimes({0}), out.times);
}

TEST_F(Rn191Test, TimeInNoMatchReturnsEmpty) {
    std::vector<int64_t> values = {kBase + 100};
    QueryOutcome out =
        QueryTimes(Dir() + "/p5.tsfile", TimeFilter::in(values, false), 0);
    EXPECT_EQ(E_OK, out.ret);
    EXPECT_TRUE(out.times.empty());
}

TEST_F(Rn191Test, SingleRowPagesFullyFilteredBetweenHits) {
    std::vector<int64_t> values = {kBase + 0, kBase + 5, kBase + 20};
    QueryOutcome out =
        QueryTimes(Dir() + "/p1.tsfile", TimeFilter::in(values, false), 0);
    EXPECT_EQ(E_OK, out.ret);
    EXPECT_EQ(ExpectedTimes({0, 5, 20}), out.times);
}

TEST_F(Rn191Test, NarrowTimeBetween) {
    QueryOutcome out = QueryTimes(
        Dir() + "/p5.tsfile", TimeFilter::between(kBase + 7, kBase + 10, false),
        0);
    EXPECT_EQ(E_OK, out.ret);
    EXPECT_EQ(ExpectedTimes({7, 8, 9, 10}), out.times);
}

TEST_F(Rn191Test, NotBetweenAcrossPageSizes) {
    for (int page_rows : {2, 3, 4, 5, 7}) {
        const std::string path =
            Dir() + "/not_between_p" + std::to_string(page_rows) + ".tsfile";
        ASSERT_EQ(0, Build(path, page_rows)) << "page_rows=" << page_rows;
        QueryOutcome out =
            QueryTimes(path, TimeFilter::between(kBase + 7, kBase + 10, true), 0);
        EXPECT_EQ(E_OK, out.ret) << "page_rows=" << page_rows;
        EXPECT_EQ(ExpectedTimes(RowsOutside(7, 10)), out.times)
            << "page_rows=" << page_rows;
    }
}

TEST_F(Rn191Test, NotInWithHoles) {
    std::vector<int64_t> values = {kBase + 7, kBase + 8, kBase + 9,
                                   kBase + 10};
    QueryOutcome out =
        QueryTimes(Dir() + "/p5.tsfile", TimeFilter::in(values, true), 0);
    EXPECT_EQ(E_OK, out.ret);
    EXPECT_EQ(ExpectedTimes(RowsOutside(7, 10)), out.times);
}

TEST_F(Rn191Test, SingleTimestampInLaterPage) {
    std::vector<int64_t> values = {kBase + 19};
    QueryOutcome out =
        QueryTimes(Dir() + "/p5.tsfile", TimeFilter::in(values, false), 0);
    EXPECT_EQ(E_OK, out.ret);
    EXPECT_EQ(ExpectedTimes({19}), out.times);
}

TEST_F(Rn191Test, AlignedMultiColumnControl) {
    std::vector<int64_t> values = {kBase + 1, kBase + 8, kBase + 15};
    QueryOutcome out =
        QueryTimes(Dir() + "/p5.tsfile", TimeFilter::in(values, false), 0, true);
    EXPECT_EQ(E_OK, out.ret);
    EXPECT_EQ(ExpectedTimes({1, 8, 15}), out.times);
}
