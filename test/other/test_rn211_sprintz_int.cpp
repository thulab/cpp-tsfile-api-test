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

// TsFile-211: SPRINTZ-encoded INT32/INT64 columns must return exact values for
// wide-range, min/max-alternating and mixed extreme data (silent data
// corruption regression). PLAIN is used as a control on the same read path.

#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

#include "common/global.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "file/local_random_access_read_file.h"
#include "file/write_file.h"
#include "reader/result_set.h"
#include "table_query_test_support.h"
#include "writer/tsfile_table_writer.h"

using namespace storage;  // NOLINT
using namespace common;   // NOLINT

namespace {

constexpr int kRows = 1000;
const std::string kDir = "/tmp/tsfile211";
const std::string kTable = "t211_sprintz";

enum class Mode { PLAIN_SEQ, MIN_MAX, BIG_RAND, MIXED };

int32_t ValueI32(Mode mode, int r) {
    switch (mode) {
        case Mode::PLAIN_SEQ:
            return static_cast<int32_t>(r);
        case Mode::MIN_MAX:
            return (r % 2) ? INT32_MAX : INT32_MIN;
        case Mode::BIG_RAND: {
            uint32_t x = static_cast<uint32_t>(r) * 2654435761u;
            if (x == 0x80000000u) x = 0x80000001u;
            if (x == 0x7FFFFFFFu) x = 0x7FFFFFFEu;
            return static_cast<int32_t>(x);
        }
        case Mode::MIXED:
            switch (r % 10) {
                case 0:
                    return INT32_MIN;
                case 1:
                    return INT32_MAX;
                case 2:
                    return 0;
                case 3:
                    return -1;
                case 4:
                    return 1;
                default:
                    return static_cast<int32_t>(static_cast<uint32_t>(r) *
                                                2654435761u);
            }
    }
    return 0;
}

int64_t ValueI64(Mode mode, int r) {
    switch (mode) {
        case Mode::PLAIN_SEQ:
            return static_cast<int64_t>(r);
        case Mode::MIN_MAX:
            return (r % 2) ? INT64_MAX : INT64_MIN;
        case Mode::BIG_RAND: {
            uint64_t x = static_cast<uint64_t>(r) * 0x9E3779B97F4A7C15ull;
            if (x == 0x8000000000000000ull) x = 0x8000000000000001ull;
            if (x == 0x7FFFFFFFFFFFFFFFull) x = 0x7FFFFFFFFFFFFFFEull;
            return static_cast<int64_t>(x);
        }
        case Mode::MIXED:
            switch (r % 10) {
                case 0:
                    return INT64_MIN;
                case 1:
                    return INT64_MAX;
                case 2:
                    return 0;
                case 3:
                    return -1;
                case 4:
                    return 1;
                default:
                    return static_cast<int64_t>(static_cast<uint64_t>(r) *
                                                0x9E3779B97F4A7C15ull);
            }
    }
    return 0;
}

const char* ModeName(Mode mode) {
    switch (mode) {
        case Mode::PLAIN_SEQ:
            return "plain";
        case Mode::MIN_MAX:
            return "minmax";
        case Mode::BIG_RAND:
            return "bigrand";
        case Mode::MIXED:
            return "mixed";
    }
    return "?";
}

const char* EncodingName(TSEncoding encoding) {
    return encoding == SPRINTZ ? "sprintz" : "plain";
}

struct Outcome {
    int query_ret = -1;
    int rows = 0;
    int mismatches = 0;
};

Outcome RunCase(TSDataType type, TSEncoding encoding, Mode mode) {
    Outcome out;
    const std::string path = kDir + "/" + (type == INT64 ? "i64_" : "i32_") +
                             EncodingName(encoding) + "_" + ModeName(mode) +
                             ".tsfile";
    std::filesystem::remove(path);
    std::vector<ColumnSchema> cols;
    cols.emplace_back("v", type, UNCOMPRESSED, encoding, ColumnCategory::FIELD);
    TableSchema schema(kTable, cols);
    WriteFile file;
    if (file.create(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0666) != E_OK) {
        return out;
    }
    {
        TsFileTableWriter writer(&file, &schema);
        Tablet tablet(kTable, {"v"}, {type}, {ColumnCategory::FIELD}, kRows);
        for (int r = 0; r < kRows; ++r) {
            tablet.add_timestamp(r, r);
            if (type == INT64) {
                tablet.add_value(r, 0, ValueI64(mode, r));
            } else {
                tablet.add_value(r, 0, ValueI32(mode, r));
            }
        }
        if (writer.write_table(tablet) != E_OK || writer.close() != E_OK) {
            return out;
        }
    }
    LocalRandomAccessReadFile read_file;
    if (read_file.open(path) != E_OK) {
        return out;
    }
    probecompat::TableQueryExecutorCompat executor(&read_file, -1);
    ResultSet* rs = nullptr;
    out.query_ret = executor.query(kTable, {"v"}, nullptr, nullptr, nullptr, 0,
                                   -1, rs);
    if (out.query_ret != E_OK || rs == nullptr) {
        return out;
    }
    bool has_next = false;
    int ret = rs->next(has_next);
    while (ret == E_OK && has_next) {
        if (type == INT64) {
            const int64_t expected = ValueI64(mode, out.rows);
            if (rs->is_null(2) || rs->get_int64_at(2) != expected) {
                ++out.mismatches;
            }
        } else {
            const int32_t expected = ValueI32(mode, out.rows);
            if (rs->is_null(2) || rs->get_int32_at(2) != expected) {
                ++out.mismatches;
            }
        }
        ++out.rows;
        ret = rs->next(has_next);
    }
    out.query_ret = ret;
    executor.destroy_query_data_set(rs);
    return out;
}

}  // namespace

class Rn211SprintzTest : public ::testing::Test {
   protected:
    void SetUp() override {
        libtsfile_init();
        std::filesystem::remove_all(kDir);
        std::filesystem::create_directories(kDir);
    }

    void TearDown() override {
        std::filesystem::remove_all(kDir);
        libtsfile_destroy();
    }
};

TEST_F(Rn211SprintzTest, Int32WideRangeValues) {
    for (Mode mode : {Mode::PLAIN_SEQ, Mode::MIN_MAX, Mode::BIG_RAND,
                      Mode::MIXED}) {
        Outcome out = RunCase(INT32, SPRINTZ, mode);
        EXPECT_EQ(E_OK, out.query_ret) << ModeName(mode);
        EXPECT_EQ(kRows, out.rows) << ModeName(mode);
        EXPECT_EQ(0, out.mismatches) << ModeName(mode);
    }
}

TEST_F(Rn211SprintzTest, Int64WideRangeValues) {
    for (Mode mode : {Mode::PLAIN_SEQ, Mode::MIN_MAX, Mode::BIG_RAND,
                      Mode::MIXED}) {
        Outcome out = RunCase(INT64, SPRINTZ, mode);
        EXPECT_EQ(E_OK, out.query_ret) << ModeName(mode);
        EXPECT_EQ(kRows, out.rows) << ModeName(mode);
        EXPECT_EQ(0, out.mismatches) << ModeName(mode);
    }
}

TEST_F(Rn211SprintzTest, PlainEncodingControl) {
    for (Mode mode : {Mode::MIN_MAX, Mode::BIG_RAND}) {
        Outcome i32 = RunCase(INT32, PLAIN, mode);
        EXPECT_EQ(E_OK, i32.query_ret) << ModeName(mode);
        EXPECT_EQ(kRows, i32.rows) << ModeName(mode);
        EXPECT_EQ(0, i32.mismatches) << ModeName(mode);
        Outcome i64 = RunCase(INT64, PLAIN, mode);
        EXPECT_EQ(E_OK, i64.query_ret) << ModeName(mode);
        EXPECT_EQ(kRows, i64.rows) << ModeName(mode);
        EXPECT_EQ(0, i64.mismatches) << ModeName(mode);
    }
}
