#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <string>
#include <vector>

#include "common/db_common.h"
#include "common/row_record.h"
#include "fs_compat.h"
#include "reader/qds_without_timegenerator.h"
#include "reader/tsfile_reader.h"

using namespace common;
using namespace storage;

namespace {

fs_compat::path RepoRoot() {
    char result[PATH_MAX];
    ssize_t count = readlink("/proc/self/exe", result, PATH_MAX);
    fs_compat::path root(std::string(result, count > 0 ? count : 0));
    while (!root.empty() && !fs_compat::exists(root / "data")) {
        root = root.parent_path();
    }
    return root;
}

uint32_t FindColumn(QDSWithoutTimeGenerator* qds, const std::string& name) {
    auto meta = qds->get_metadata();
    for (uint32_t i = 1; i <= meta->get_column_count(); ++i) {
        if (meta->get_column_name(i) == name) {
            return i;
        }
    }
    return 0;
}

}  // namespace

// RN-170：C++ 读取 Java（rc/2.5.1，默认编码）写出的非 ASCII 设备路径树文件。
// fixture = fixtures/rn170/java_tree_nonascii.tsfile
// 生成参数：device=root.测试.设备1，测点=温度/湿度，10 行；
//   时间戳 1000..1009，温度 20..29，湿度 50..59。生成命令见 fixtures/rn170/README.md。
TEST(Rn170JavaNonAsciiCrossLang, CppReadsJavaWrittenNonAsciiTree) {
    // SDK 读路径的列解码依赖 libtsfile_init() 创建的进程级 worker pool；
    // 未初始化时解码阶段会卡死（见 test_tsfile_cli_interop.cpp 同款说明）。
    ASSERT_EQ(E_OK, storage::libtsfile_init());

    fs_compat::path root = RepoRoot();
    ASSERT_FALSE(root.empty()) << "repository root containing data/ not found";
    fs_compat::path fixture = root / "fixtures" / "rn170" / "java_tree_nonascii.tsfile";
    ASSERT_TRUE(fs_compat::exists(fixture)) << "fixture missing: " << fixture.string();

    TsFileReader reader;
    ASSERT_EQ(E_OK, reader.open(fixture.string()));

    std::vector<std::string> paths = {"root.测试.设备1.温度", "root.测试.设备1.湿度"};
    ResultSet* result = nullptr;
    ASSERT_EQ(E_OK, reader.query(paths, INT64_MIN, INT64_MAX, result));
    ASSERT_NE(nullptr, result);
    auto* qds = dynamic_cast<QDSWithoutTimeGenerator*>(result);
    ASSERT_NE(nullptr, qds);

    uint32_t idx_temp = FindColumn(qds, "root.测试.设备1.温度");
    uint32_t idx_humi = FindColumn(qds, "root.测试.设备1.湿度");
    EXPECT_NE(0u, idx_temp) << "non-ASCII device path lost (bloom hash mismatch?)";
    EXPECT_NE(0u, idx_humi) << "non-ASCII device path lost (bloom hash mismatch?)";

    int64_t rows = 0;
    int64_t mismatches = 0;
    bool has_next = false;
    while (qds->next(has_next) == E_OK && has_next) {
        RowRecord* rec = qds->get_row_record();
        if (rec->get_timestamp() != 1000 + rows) {
            mismatches++;
        }
        if (idx_temp != 0) {
            if (qds->is_null(idx_temp)) {
                mismatches++;
            } else if (qds->get_value<double>(idx_temp) !=
                       20.0 + static_cast<double>(rows)) {
                mismatches++;
            }
        }
        if (idx_humi != 0) {
            if (qds->is_null(idx_humi)) {
                mismatches++;
            } else if (qds->get_value<double>(idx_humi) !=
                       50.0 + static_cast<double>(rows)) {
                mismatches++;
            }
        }
        rows++;
    }
    reader.destroy_query_data_set(result);
    reader.close();

    EXPECT_EQ(10, rows) << "rows mismatch: series under non-ASCII device path lost";
    EXPECT_EQ(0, mismatches) << "value mismatches against Java-written fixture";
}
