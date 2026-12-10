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

// TsFile-204: a multi-path query must keep a typed NULL column for a selected
// series that exists in the file but has no data inside the query range.
// Column order/types and 1-based index access must stay stable (time = 1).

#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

#include "common/record.h"
#include "common/schema.h"
#include "common/tsfile_common.h"
#include "reader/tsfile_reader.h"
#include "writer/tsfile_writer.h"

using namespace storage;  // NOLINT

namespace {

const std::string kDevice = "root.d";
const std::string kDir = "/tmp/tsfile204";

class Rn204MultiPathNullTest : public ::testing::Test {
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

    std::string Build() {
        const std::string path = kDir + "/multi_path.tsfile";
        TsFileWriter writer;
        EXPECT_EQ(common::E_OK,
                  writer.open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0666));
        for (const char* name : {"v1", "v2", "v3"}) {
            EXPECT_EQ(common::E_OK,
                      writer.register_timeseries(
                          kDevice, MeasurementSchema(name, common::INT64,
                                                     common::PLAIN,
                                                     common::UNCOMPRESSED)));
        }
        // v1/v3 have data inside [1000,1001]; v2 only outside (t=100).
        for (int64_t t : {1000LL, 1001LL}) {
            storage::TsRecord record(t, kDevice);
            record.add_point("v1", t * 10);
            record.add_point("v3", t * 30);
            EXPECT_EQ(common::E_OK, writer.write_record(record));
        }
        storage::TsRecord outside(100, kDevice);
        outside.add_point("v2", static_cast<int64_t>(200));
        EXPECT_EQ(common::E_OK, writer.write_record(outside));
        EXPECT_EQ(common::E_OK, writer.flush());
        EXPECT_EQ(common::E_OK, writer.close());
        return path;
    }
};

}  // namespace

TEST_F(Rn204MultiPathNullTest, EmptySeriesKeepsNullColumn) {
    const std::string path = Build();
    TsFileReader reader;
    ASSERT_EQ(common::E_OK, reader.open(path.c_str()));

    std::vector<std::string> paths = {"root.d.v1", "root.d.v2", "root.d.v3"};
    ResultSet* result = nullptr;
    ASSERT_EQ(common::E_OK, reader.query(paths, 1000, 1001, result));
    ASSERT_NE(nullptr, result);

    auto metadata = result->get_metadata();
    ASSERT_NE(nullptr, metadata);
    EXPECT_EQ(4u, metadata->get_column_count());
    EXPECT_EQ(std::string("root.d.v1"), metadata->get_column_name(2));
    EXPECT_EQ(std::string("root.d.v2"), metadata->get_column_name(3));
    EXPECT_EQ(std::string("root.d.v3"), metadata->get_column_name(4));

    int rows = 0;
    bool has_next = false;
    while (result->next(has_next) == common::E_OK && has_next) {
        const int64_t timestamp = 1000 + rows;
        EXPECT_TRUE(result->is_null(3)) << "v2 must stay a NULL column";
        EXPECT_FALSE(result->is_null(2));
        EXPECT_EQ(timestamp * 10, result->get_int64_at(2));
        EXPECT_FALSE(result->is_null(4));
        EXPECT_EQ(timestamp * 30, result->get_int64_at(4));
        ++rows;
    }
    EXPECT_EQ(2, rows);
    reader.destroy_query_data_set(result);
    reader.close();
}
