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

// TsFile-213: table-model column names around the old 1024-byte ChunkHeader
// limit must be written and read back successfully (fix dfcfeaf26), and
// `tsfile-cli count` must handle the same files.

#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

#include "cli_test_support.h"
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

const std::string kDir = "/tmp/tsfile213";
const std::string kTable = "tbl_names";
constexpr int kRows = 10;

std::string ColumnName(int length) {
    return std::string(static_cast<size_t>(length), 'v');
}

std::string Build(int length) {
    const std::string path = kDir + "/name_len_" + std::to_string(length) +
                             ".tsfile";
    std::filesystem::remove(path);
    const std::string field = ColumnName(length);
    std::vector<ColumnSchema> cols;
    cols.emplace_back("tag", STRING, UNCOMPRESSED, PLAIN, ColumnCategory::TAG);
    cols.emplace_back(field, INT32, UNCOMPRESSED, ZIGZAG, ColumnCategory::FIELD);
    TableSchema schema(kTable, cols);
    WriteFile file;
    if (file.create(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0666) != E_OK) {
        return "";
    }
    TsFileTableWriter writer(&file, &schema);
    Tablet tablet(kTable, {"tag", field}, {STRING, INT32},
                  {ColumnCategory::TAG, ColumnCategory::FIELD}, kRows);
    for (int r = 0; r < kRows; ++r) {
        tablet.add_timestamp(r, r);
        tablet.add_value(r, 0, "tagv");
        tablet.add_value(r, 1, static_cast<int32_t>(r * 3));
    }
    if (writer.write_table(tablet) != E_OK || writer.close() != E_OK) {
        return "";
    }
    return path;
}

}  // namespace

class Rn213LongColumnTest : public ::testing::Test {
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

TEST_F(Rn213LongColumnTest, BoundaryLengthsReadBack) {
    for (int length : {1014, 1015, 1016, 1017, 1018}) {
        const std::string path = Build(length);
        ASSERT_FALSE(path.empty()) << "length=" << length;
        const std::string field = ColumnName(length);

        LocalRandomAccessReadFile read_file;
        ASSERT_EQ(E_OK, read_file.open(path)) << "length=" << length;
        probecompat::TableQueryExecutorCompat executor(&read_file, -1);
        ResultSet* rs = nullptr;
        ASSERT_EQ(E_OK, executor.query(kTable, {"tag", field}, nullptr, nullptr,
                                       nullptr, 0, -1, rs))
            << "length=" << length;
        ASSERT_NE(nullptr, rs) << "length=" << length;
        int rows = 0;
        bool has_next = false;
        while (rs->next(has_next) == E_OK && has_next) {
            EXPECT_EQ(rows, rs->get_int64_at(1)) << "length=" << length;
            EXPECT_FALSE(rs->is_null(3)) << "length=" << length;
            EXPECT_EQ(rows * 3, rs->get_int32_at(3)) << "length=" << length;
            ++rows;
        }
        EXPECT_EQ(kRows, rows) << "length=" << length;
        executor.destroy_query_data_set(rs);
    }
}

TEST_F(Rn213LongColumnTest, CliCountHandlesLongNames) {
    for (int length : {1017, 1018}) {
        const std::string path = Build(length);
        ASSERT_FALSE(path.empty()) << "length=" << length;
        cli_test::CliResult result =
            cli_test::RunCli({"count", "-t", kTable, "-f", "csv", path});
        EXPECT_EQ(0, result.code) << "length=" << length << ": " << result.err;
        EXPECT_NE(std::string::npos, result.out.find("row_count"))
            << "length=" << length << ": " << result.out;
        EXPECT_NE(std::string::npos, result.out.find("10"))
            << "length=" << length << ": " << result.out;
    }
}
