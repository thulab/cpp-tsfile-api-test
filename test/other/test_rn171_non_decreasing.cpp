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

// TsFile-171: allow_non_decreasing_timestamps switch (C++).
// Cases 1-3, 9, 10, 14, 17, 21, 23, 25, 27, 28, 30, 32.

#include "file/restorable_tsfile_io_writer.h"
#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "common/db_common.h"
#include "common/global.h"
#include "common/record.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "common/tsfile_common.h"
#include "file/write_file.h"
#include "reader/result_set.h"
#include "reader/tsfile_reader.h"
#include "writer/tsfile_table_writer.h"
#include "writer/tsfile_writer.h"

using namespace storage;  // NOLINT

namespace {

constexpr int kDevices = 100;
constexpr int kFloatMeas = 50;
constexpr int kDoubleMeas = 50;
constexpr int kRows = 100;
constexpr int64_t kBaseTime = 0;
const std::string kDir = "/tmp/tsfile171";
const std::string kFixtureDir = "/tmp/tsfile171_fixtures";

std::string Pad2(int v) {
    char buf[8];
    snprintf(buf, sizeof(buf), "%02d", v);
    return buf;
}

std::string Pad3(int v) {
    char buf[8];
    snprintf(buf, sizeof(buf), "%03d", v);
    return buf;
}

std::string DeviceName(int d) { return "root.db171.d" + Pad3(d); }

std::string MeasurementName(int m) {
    return m < kFloatMeas ? "f" + Pad2(m) : "d" + Pad2(m - kFloatMeas);
}

common::TSDataType MeasurementType(int m) {
    return m < kFloatMeas ? common::FLOAT : common::DOUBLE;
}

int64_t TsForRow(int r) { return r - r / 10; }

float FloatValue(int64_t index) {
    static const float special[] = {0.0f, -0.0f, std::numeric_limits<float>::max(),
                                    -std::numeric_limits<float>::max(), 1.5f, -2.5f};
    const int k = static_cast<int>(index % 64);
    if (k < static_cast<int>(sizeof(special) / sizeof(special[0]))) {
        return special[k];
    }
    return static_cast<float>((index % 2000) - 1000) * 0.25f;
}

double DoubleValue(int64_t index) {
    static const double special[] = {
        0.0, -0.0, std::numeric_limits<double>::max(),
        -std::numeric_limits<double>::max(), std::numeric_limits<double>::denorm_min(),
        -std::numeric_limits<double>::denorm_min(), std::numeric_limits<double>::quiet_NaN(),
        std::numeric_limits<double>::infinity(),
        -std::numeric_limits<double>::infinity()};
    const int k = static_cast<int>(index % 64);
    if (k < static_cast<int>(sizeof(special) / sizeof(special[0]))) {
        return special[k];
    }
    return static_cast<double>(((index * 3) % 4000) - 2000) * 0.5;
}

std::string PathFor(const std::string& name) { return kDir + "/" + name; }

static int64_t FileSizeOf(const std::string& path) {
    std::ifstream in(path, std::ios::binary | std::ios::ate);
    return in ? static_cast<int64_t>(in.tellg()) : -1;
}

static void CorruptFileTail(const std::string& path, int num_bytes) {
    const int64_t full_size = FileSizeOf(path);
    std::ofstream out(path, std::ios::binary | std::ios::in);
    out.seekp(full_size - static_cast<std::streamoff>(num_bytes));
    for (int i = 0; i < num_bytes; ++i) {
        out.put(0);
    }
    out.close();
}

int64_t BitsOf(float v) {
    int64_t out = 0;
    uint32_t bits = 0;
    std::memcpy(&bits, &v, sizeof(bits));
    out = static_cast<int64_t>(bits);
    return out;
}

int64_t BitsOf(double v) {
    int64_t bits = 0;
    std::memcpy(&bits, &v, sizeof(bits));
    return bits;
}

}  // namespace

class Rn171Test : public ::testing::Test {
   protected:
    void SetUp() override {
        libtsfile_init();
        std::filesystem::remove_all(kDir);
        mkdir(kDir.c_str(), 0755);
        common::set_allow_non_decreasing_timestamps(true);
    }

    void TearDown() override {
        common::set_allow_non_decreasing_timestamps(false);
        std::filesystem::remove_all(kDir);
    }

    void WriteTree(const std::string& path, bool aligned) {
        TsFileWriter writer;
        ASSERT_EQ(common::E_OK, writer.open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0666));
        for (int d = 0; d < kDevices; ++d) {
            const std::string device = DeviceName(d);
            if (aligned) {
                std::vector<MeasurementSchema*> schemas;
                for (int m = 0; m < kFloatMeas + kDoubleMeas; ++m) {
                    schemas.push_back(
                        new MeasurementSchema(MeasurementName(m), MeasurementType(m),
                                              common::GORILLA, common::LZ4));
                }
                ASSERT_EQ(common::E_OK, writer.register_aligned_timeseries(device, schemas));
            } else {
                for (int m = 0; m < kFloatMeas + kDoubleMeas; ++m) {
                    ASSERT_EQ(common::E_OK,
                              writer.register_timeseries(
                                  device, MeasurementSchema(MeasurementName(m),
                                                            MeasurementType(m),
                                                            common::GORILLA, common::LZ4)));
                }
            }
        }
        for (int d = 0; d < kDevices; ++d) {
            const std::string device = DeviceName(d);
            for (int r = 0; r < kRows; ++r) {
                TsRecord record(kBaseTime + TsForRow(r), device);
                for (int m = 0; m < kFloatMeas + kDoubleMeas; ++m) {
                    const int64_t index = static_cast<int64_t>(r) * (kFloatMeas + kDoubleMeas) + m;
                    if (m < kFloatMeas) {
                        record.add_point(MeasurementName(m), FloatValue(index));
                    } else {
                        record.add_point(MeasurementName(m), DoubleValue(index));
                    }
                }
                ASSERT_EQ(common::E_OK,
                          aligned ? writer.write_record_aligned(record)
                                  : writer.write_record(record));
            }
        }
        ASSERT_EQ(common::E_OK, writer.close());
    }

    void CheckTree(const std::string& path) {
        TsFileReader reader;
        ASSERT_EQ(common::E_OK, reader.open(path.c_str()));
        int64_t total_rows = 0;
        for (int d = 0; d < kDevices; ++d) {
            const std::string device = DeviceName(d);
            std::vector<std::string> paths;
            for (int m = 0; m < kFloatMeas + kDoubleMeas; ++m) {
                paths.push_back(device + "." + MeasurementName(m));
            }
            ResultSet* result = nullptr;
            ASSERT_EQ(common::E_OK, reader.query(paths, kBaseTime, kBaseTime + kRows, result));
            ASSERT_NE(nullptr, result);
            int r = 0;
            bool has_next = false;
            while (IS_SUCC(result->next(has_next)) && has_next) {
                const int64_t timestamp = result->get_int64_at(1);
                EXPECT_EQ(timestamp, kBaseTime + TsForRow(r));
                for (int m = 0; m < kFloatMeas + kDoubleMeas; ++m) {
                    const int64_t index =
                        static_cast<int64_t>(r) * (kFloatMeas + kDoubleMeas) + m;
                    if (m < kFloatMeas) {
                        float actual = result->get_float_at(static_cast<uint32_t>(m + 2));
                        EXPECT_EQ(BitsOf(actual), BitsOf(FloatValue(index)))
                            << device << " row " << r << " f" << m;
                    } else {
                        double actual = result->get_double_at(static_cast<uint32_t>(m + 2));
                        EXPECT_EQ(BitsOf(actual), BitsOf(DoubleValue(index)))
                            << device << " row " << r << " d" << m;
                    }
                }
                r++;
            }
            EXPECT_EQ(r, kRows) << device;
            total_rows += r;
            delete result;
        }
        reader.close();
        EXPECT_EQ(total_rows, static_cast<int64_t>(kDevices) * kRows);
    }
};

TEST_F(Rn171Test, TreeNonAlignedLargeScale) {
    const std::string path = PathFor("tree_non_aligned.tsfile");
    WriteTree(path, false);
    CheckTree(path);
}

TEST_F(Rn171Test, TreeAlignedLargeScale) {
    const std::string path = PathFor("tree_aligned.tsfile");
    WriteTree(path, true);
    CheckTree(path);
}

TEST_F(Rn171Test, SinglePointWrite) {
    const std::string path = PathFor("single_point.tsfile");
    {
        TsFileWriter writer;
        ASSERT_EQ(common::E_OK, writer.open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0666));
        ASSERT_EQ(common::E_OK,
                  writer.register_timeseries(
                      "root.db171.sp",
                      MeasurementSchema("v", common::INT64, common::PLAIN, common::LZ4)));
        TsRecord first(100, "root.db171.sp");
        first.add_point("v", static_cast<int64_t>(1));
        TsRecord second(100, "root.db171.sp");
        second.add_point("v", static_cast<int64_t>(2));
        ASSERT_EQ(common::E_OK, writer.write_record(first));
        ASSERT_EQ(common::E_OK, writer.write_record(second));
        ASSERT_EQ(common::E_OK, writer.close());
    }
    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(path.c_str()));
    std::vector<std::string> paths{"root.db171.sp.v"};
    ResultSet* result = nullptr;
    ASSERT_EQ(common::E_OK, reader.query(paths, 0, 1000, result));
    int rows = 0;
    bool has_next = false;
    while (IS_SUCC(result->next(has_next)) && has_next) {
        rows++;
    }
    delete result;
    reader.close();
    EXPECT_EQ(rows, 2);
}

TEST_F(Rn171Test, ReopenAppend) {
    const std::string path = PathFor("reopen.tsfile");
    {
        TsFileWriter writer;
        ASSERT_EQ(common::E_OK, writer.open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0666));
        ASSERT_EQ(common::E_OK,
                  writer.register_timeseries(
                      "root.db171.ro",
                      MeasurementSchema("v", common::INT64, common::PLAIN, common::LZ4)));
        TsRecord record(100, "root.db171.ro");
        record.add_point("v", static_cast<int64_t>(1));
        ASSERT_EQ(common::E_OK, writer.write_record(record));
        ASSERT_EQ(common::E_OK, writer.close());
    }
    {
        // Simulate a crash tail, then recover; append must work after recovery.
        CorruptFileTail(path, 3);
        RestorableTsFileIOWriter rw;
        ASSERT_EQ(common::E_OK, rw.open(path, true));
        ASSERT_TRUE(rw.can_write());
        TsFileWriter writer;
        ASSERT_EQ(common::E_OK, writer.init(&rw));
        TsRecord equal(100, "root.db171.ro");
        equal.add_point("v", static_cast<int64_t>(2));
        EXPECT_EQ(common::E_OK, writer.write_record(equal));
        TsRecord decreasing(99, "root.db171.ro");
        decreasing.add_point("v", static_cast<int64_t>(3));
        EXPECT_NE(common::E_OK, writer.write_record(decreasing));
        ASSERT_EQ(common::E_OK, writer.close());
        rw.close();
    }
    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(path.c_str()));
    std::vector<std::string> paths{"root.db171.ro.v"};
    ResultSet* result = nullptr;
    ASSERT_EQ(common::E_OK, reader.query(paths, 0, 1000, result));
    int rows = 0;
    bool has_next = false;
    while (IS_SUCC(result->next(has_next)) && has_next) {
        rows++;
    }
    delete result;
    reader.close();
    EXPECT_EQ(rows, 2);
}

TEST_F(Rn171Test, ReopenAppendDisabled) {
    common::set_allow_non_decreasing_timestamps(false);
    const std::string path = PathFor("reopen_off.tsfile");
    {
        TsFileWriter writer;
        ASSERT_EQ(common::E_OK, writer.open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0666));
        ASSERT_EQ(common::E_OK,
                  writer.register_timeseries(
                      "root.db171.rdo",
                      MeasurementSchema("v", common::INT64, common::PLAIN, common::LZ4)));
        TsRecord record(100, "root.db171.rdo");
        record.add_point("v", static_cast<int64_t>(1));
        ASSERT_EQ(common::E_OK, writer.write_record(record));
        ASSERT_EQ(common::E_OK, writer.close());
    }
    {
        // Simulate a crash tail, then recover; append must work after recovery.
        CorruptFileTail(path, 3);
        RestorableTsFileIOWriter rw;
        ASSERT_EQ(common::E_OK, rw.open(path, true));
        ASSERT_TRUE(rw.can_write());
        TsFileWriter writer;
        ASSERT_EQ(common::E_OK, writer.init(&rw));
        TsRecord equal(100, "root.db171.rdo");
        equal.add_point("v", static_cast<int64_t>(2));
        EXPECT_NE(common::E_OK, writer.write_record(equal));
        ASSERT_EQ(common::E_OK, writer.close());
        rw.close();
    }
}

TEST_F(Rn171Test, RejectDecreasing) {
    const std::string path = PathFor("decreasing.tsfile");
    TsFileWriter writer;
    ASSERT_EQ(common::E_OK, writer.open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0666));
    ASSERT_EQ(common::E_OK,
              writer.register_timeseries(
                  "root.db171.dec",
                  MeasurementSchema("v", common::INT64, common::PLAIN, common::LZ4)));
    TsRecord first(100, "root.db171.dec");
    first.add_point("v", static_cast<int64_t>(1));
    ASSERT_EQ(common::E_OK, writer.write_record(first));
    TsRecord second(99, "root.db171.dec");
    second.add_point("v", static_cast<int64_t>(2));
    EXPECT_NE(common::E_OK, writer.write_record(second));
    ASSERT_EQ(common::E_OK, writer.close());
}

TEST_F(Rn171Test, RejectSideEffects) {
    const std::string path = PathFor("side_effects.tsfile");
    {
        TsFileWriter writer;
        ASSERT_EQ(common::E_OK, writer.open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0666));
        ASSERT_EQ(common::E_OK,
                  writer.register_timeseries(
                      "root.db171.se",
                      MeasurementSchema("v", common::INT64, common::PLAIN, common::LZ4)));
        TsRecord first(100, "root.db171.se");
        first.add_point("v", static_cast<int64_t>(1));
        ASSERT_EQ(common::E_OK, writer.write_record(first));
        TsRecord bad(99, "root.db171.se");
        bad.add_point("v", static_cast<int64_t>(2));
        EXPECT_NE(common::E_OK, writer.write_record(bad));
        TsRecord next(101, "root.db171.se");
        next.add_point("v", static_cast<int64_t>(3));
        EXPECT_EQ(common::E_OK, writer.write_record(next));
        ASSERT_EQ(common::E_OK, writer.close());
    }
    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(path.c_str()));
    std::vector<std::string> paths{"root.db171.se.v"};
    ResultSet* result = nullptr;
    ASSERT_EQ(common::E_OK, reader.query(paths, 0, 1000, result));
    int rows = 0;
    bool has_next = false;
    while (IS_SUCC(result->next(has_next)) && has_next) {
        rows++;
    }
    delete result;
    reader.close();
    EXPECT_EQ(rows, 2);
}

TEST_F(Rn171Test, WriteTreeDupsFixture) {
    std::filesystem::create_directories(kFixtureDir);
    const std::string path = kFixtureDir + "/tree_int32_plain_dups.tsfile";
    std::filesystem::remove(path);
    TsFileWriter writer;
    ASSERT_EQ(common::E_OK, writer.open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0666));
    ASSERT_EQ(common::E_OK,
              writer.register_timeseries(
                  "root.db171.dups",
                  MeasurementSchema("v", common::INT32, common::PLAIN, common::LZ4)));
    const int32_t values[3] = {1, 2, 3};
    for (int r = 0; r < 3; ++r) {
        TsRecord record(r / 2, "root.db171.dups");
        record.add_point("v", values[r]);
        ASSERT_EQ(common::E_OK, writer.write_record(record));
    }
    ASSERT_EQ(common::E_OK, writer.close());
}

TEST_F(Rn171Test, WriteTableDupsFixture) {
    std::filesystem::create_directories(kFixtureDir);
    const std::string path = kFixtureDir + "/table_int32_plain_dups.tsfile";
    std::vector<common::ColumnSchema> columns;
    columns.emplace_back("tag0", common::STRING, common::LZ4, common::PLAIN,
                         common::ColumnCategory::TAG);
    columns.emplace_back("v", common::INT32, common::LZ4, common::PLAIN,
                         common::ColumnCategory::FIELD);
    TableSchema schema("t171_dups", columns);
    WriteFile write_file;
    ASSERT_EQ(common::E_OK, write_file.create(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0666));
    TsFileTableWriter writer(&write_file, &schema);
    ASSERT_EQ(common::E_OK, writer.get_error());
    Tablet tablet(schema.get_table_name(), schema.get_measurement_names(),
                  schema.get_data_types(), schema.get_column_categories(), 3);
    const int32_t values[3] = {1, 2, 3};
    for (uint32_t r = 0; r < 3; ++r) {
        ASSERT_EQ(common::E_OK, tablet.add_timestamp(r, r / 2));
        ASSERT_EQ(common::E_OK, tablet.add_value(r, 0, common::String("dev0")));
        ASSERT_EQ(common::E_OK, tablet.add_value(r, 1, values[r]));
    }
    ASSERT_EQ(common::E_OK, writer.write_table(tablet));
    ASSERT_EQ(common::E_OK, writer.close());
}

TEST_F(Rn171Test, TableMixedTimestamps) {
    const std::string path = PathFor("table_mixed.tsfile");
    std::vector<common::ColumnSchema> columns;
    columns.emplace_back("tag0", common::STRING, common::LZ4, common::PLAIN,
                         common::ColumnCategory::TAG);
    columns.emplace_back("v", common::INT32, common::LZ4, common::PLAIN,
                         common::ColumnCategory::FIELD);
    TableSchema schema("t171_mixed", columns);
    WriteFile write_file;
    ASSERT_EQ(common::E_OK, write_file.create(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0666));
    TsFileTableWriter writer(&write_file, &schema);
    ASSERT_EQ(common::E_OK, writer.get_error());
    Tablet tablet(schema.get_table_name(), schema.get_measurement_names(),
                  schema.get_data_types(), schema.get_column_categories(), 6);
    int32_t value = 1;
    for (uint32_t r = 0; r < 6; ++r) {
        ASSERT_EQ(common::E_OK, tablet.add_timestamp(r, r / 2));
        ASSERT_EQ(common::E_OK, tablet.add_value(r, 0, common::String("dev0")));
        ASSERT_EQ(common::E_OK, tablet.add_value(r, 1, value++));
    }
    ASSERT_EQ(common::E_OK, writer.write_table(tablet));
    ASSERT_EQ(common::E_OK, writer.close());
}


TEST_F(Rn171Test, FileProperty) {
    const std::string path = PathFor("prop_on.tsfile");
    {
        TsFileWriter writer;
        ASSERT_EQ(common::E_OK, writer.open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0666));
        ASSERT_EQ(common::E_OK, writer.register_timeseries(
            "root.db171.prop", MeasurementSchema("v", common::INT64, common::PLAIN, common::LZ4)));
        TsRecord record(100, "root.db171.prop");
        record.add_point("v", static_cast<int64_t>(1));
        ASSERT_EQ(common::E_OK, writer.write_record(record));
        ASSERT_EQ(common::E_OK, writer.close());
    }
    {
        TsFileReader reader;
        ASSERT_EQ(common::E_OK, reader.open(path.c_str()));
        auto props = reader.get_tsfile_properties();
        auto it = props.find(TSFILE_PROP_ALLOW_NON_DECREASING_TIMESTAMPS);
        ASSERT_NE(props.end(), it);
        EXPECT_FALSE(it->second.is_null);
        const std::string value(it->second.value.begin(), it->second.value.end());
        EXPECT_EQ(value, TSFILE_PROP_VALUE_TRUE);
        reader.close();
    }

    common::set_allow_non_decreasing_timestamps(false);
    const std::string off_path = PathFor("prop_off.tsfile");
    {
        TsFileWriter writer;
        ASSERT_EQ(common::E_OK, writer.open(off_path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0666));
        ASSERT_EQ(common::E_OK, writer.register_timeseries(
            "root.db171.prop", MeasurementSchema("v", common::INT64, common::PLAIN, common::LZ4)));
        TsRecord record(100, "root.db171.prop");
        record.add_point("v", static_cast<int64_t>(1));
        ASSERT_EQ(common::E_OK, writer.write_record(record));
        ASSERT_EQ(common::E_OK, writer.close());
    }
    {
        TsFileReader reader;
        ASSERT_EQ(common::E_OK, reader.open(off_path.c_str()));
        auto props = reader.get_tsfile_properties();
        EXPECT_EQ(props.end(), props.find(TSFILE_PROP_ALLOW_NON_DECREASING_TIMESTAMPS));
        reader.close();
    }
}

TEST_F(Rn171Test, BatchWrite) {
    const std::string path = PathFor("batch.tsfile");
    TsFileWriter writer;
    ASSERT_EQ(common::E_OK, writer.open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0666));
    ASSERT_EQ(common::E_OK, writer.register_timeseries(
        "root.db171.batch", MeasurementSchema("v", common::INT64, common::PLAIN, common::LZ4)));
    std::vector<std::string> names{"v"};
    std::vector<common::TSDataType> types{common::INT64};
    Tablet tablet("root.db171.batch", &names, &types, 2);
    ASSERT_EQ(common::E_OK, tablet.add_timestamp(0, 100));
    ASSERT_EQ(common::E_OK, tablet.add_value(0, 0, static_cast<int64_t>(1)));
    ASSERT_EQ(common::E_OK, tablet.add_timestamp(1, 100));
    ASSERT_EQ(common::E_OK, tablet.add_value(1, 0, static_cast<int64_t>(2)));
    ASSERT_EQ(common::E_OK, writer.write_tree(tablet));
    ASSERT_EQ(common::E_OK, writer.close());
}

TEST_F(Rn171Test, TabletInternalDecreasing) {
    const std::string path = PathFor("tablet_decreasing.tsfile");
    TsFileWriter writer;
    ASSERT_EQ(common::E_OK, writer.open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0666));
    ASSERT_EQ(common::E_OK, writer.register_timeseries(
        "root.db171.td", MeasurementSchema("v", common::INT64, common::PLAIN, common::LZ4)));
    std::vector<std::string> names{"v"};
    std::vector<common::TSDataType> types{common::INT64};
    Tablet tablet("root.db171.td", &names, &types, 2);
    ASSERT_EQ(common::E_OK, tablet.add_timestamp(0, 100));
    ASSERT_EQ(common::E_OK, tablet.add_value(0, 0, static_cast<int64_t>(1)));
    ASSERT_EQ(common::E_OK, tablet.add_timestamp(1, 99));
    ASSERT_EQ(common::E_OK, tablet.add_value(1, 0, static_cast<int64_t>(2)));
    EXPECT_NE(common::E_OK, writer.write_tree(tablet));
    writer.close();
}

TEST_F(Rn171Test, TableLargeScale) {
    for (int t = 0; t < 2; ++t) {
        const std::string path = PathFor("table_large_" + std::to_string(t) + ".tsfile");
        std::vector<common::ColumnSchema> columns;
        for (int i = 0; i < 10; ++i) {
            columns.emplace_back("tag" + Pad2(i), common::STRING, common::LZ4, common::PLAIN,
                                 common::ColumnCategory::TAG);
        }
        for (int i = 0; i < 1000; ++i) {
            columns.emplace_back("f" + Pad3(i),
                                 i % 2 == 0 ? common::FLOAT : common::DOUBLE,
                                 common::LZ4, common::PLAIN, common::ColumnCategory::FIELD);
        }
        TableSchema schema("t171_large_" + std::to_string(t), columns);
        WriteFile write_file;
        ASSERT_EQ(common::E_OK, write_file.create(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0666));
        TsFileTableWriter writer(&write_file, &schema);
        ASSERT_EQ(common::E_OK, writer.get_error());
        const uint32_t batch = 1000;
        for (uint32_t start = 0; start < 10000; start += batch) {
            Tablet tablet(schema.get_table_name(), schema.get_measurement_names(),
                          schema.get_data_types(), schema.get_column_categories(), batch);
            for (uint32_t r = 0; r < batch; ++r) {
                const uint32_t row = r;
                const int64_t flat = static_cast<int64_t>(start + r);
                ASSERT_EQ(common::E_OK, tablet.add_timestamp(row, TsForRow(static_cast<int>(flat))));
                for (int i = 0; i < 10; ++i) {
                    ASSERT_EQ(common::E_OK, tablet.add_value(row, i, common::String("t" + Pad2(i))));
                }
                if (flat % 7 == 0) {
                    continue;  // NULL row for FIELD columns
                }
                for (int i = 0; i < 1000; ++i) {
                    const uint32_t col = static_cast<uint32_t>(10 + i);
                    if (i % 2 == 0) {
                        ASSERT_EQ(common::E_OK, tablet.add_value(row, col, FloatValue(flat * 1000 + i)));
                    } else {
                        ASSERT_EQ(common::E_OK, tablet.add_value(row, col, DoubleValue(flat * 1000 + i)));
                    }
                }
            }
            ASSERT_EQ(common::E_OK, writer.write_table(tablet));
        }
        ASSERT_EQ(common::E_OK, writer.close());
        struct stat st;
        ASSERT_EQ(0, stat(path.c_str(), &st));
        EXPECT_GT(st.st_size, 0);
    }
}
