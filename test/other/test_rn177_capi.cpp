#include <gtest/gtest.h>

#include "cwrapper/tsfile_cwrapper.h"
#include "utils/errno_define.h"

// TsFile-177: C API parallel switches and thread count.

class Rn177CapiTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_EQ(common::E_OK, tsfile_set_parallel_read_enabled(1));
        ASSERT_EQ(common::E_OK, tsfile_set_parallel_write_enabled(1));
        ASSERT_EQ(common::E_OK, tsfile_set_thread_count(6));
    }

    void TearDown() override {
        EXPECT_EQ(common::E_OK, tsfile_set_parallel_read_enabled(1));
        EXPECT_EQ(common::E_OK, tsfile_set_parallel_write_enabled(1));
        EXPECT_EQ(common::E_OK, tsfile_set_thread_count(6));
    }
};

TEST_F(Rn177CapiTest, ReadAndWriteSwitchesPersist) {
    EXPECT_EQ(common::E_OK, tsfile_set_parallel_read_enabled(0));
    EXPECT_EQ(0, tsfile_get_parallel_read_enabled());
    EXPECT_EQ(common::E_OK, tsfile_set_parallel_read_enabled(1));
    EXPECT_EQ(1, tsfile_get_parallel_read_enabled());

    EXPECT_EQ(common::E_OK, tsfile_set_parallel_write_enabled(0));
    EXPECT_EQ(0, tsfile_get_parallel_write_enabled());
    EXPECT_EQ(common::E_OK, tsfile_set_parallel_write_enabled(1));
    EXPECT_EQ(1, tsfile_get_parallel_write_enabled());
}

TEST_F(Rn177CapiTest, ThreadCountDefaultsAndSwitchDefaults) {
    // SetUp restores the documented defaults first; the factory defaults
    // (all enabled, 6 threads) are verified from config.h / Python bindings.
    EXPECT_EQ(6, tsfile_get_thread_count());
    EXPECT_EQ(1, tsfile_get_parallel_read_enabled());
    EXPECT_EQ(1, tsfile_get_parallel_write_enabled());
}

TEST_F(Rn177CapiTest, ThreadCountBoundsRejectedAndPreserved) {
    ASSERT_EQ(common::E_OK, tsfile_set_thread_count(3));
    ASSERT_EQ(3, tsfile_get_thread_count());

    const int32_t invalid[] = {0, -1, 65, 100000};
    for (int32_t value : invalid) {
        EXPECT_EQ(common::E_INVALID_ARG, tsfile_set_thread_count(value)) << "value=" << value;
        EXPECT_EQ(3, tsfile_get_thread_count()) << "value=" << value;
    }
}

TEST_F(Rn177CapiTest, ThreadCountValidBoundsAndIdempotent) {
    for (int32_t value : {1, 64}) {
        EXPECT_EQ(common::E_OK, tsfile_set_thread_count(value)) << "value=" << value;
        EXPECT_EQ(value, tsfile_get_thread_count()) << "value=" << value;
        // Re-setting the same value must be a no-op success.
        EXPECT_EQ(common::E_OK, tsfile_set_thread_count(value)) << "value=" << value;
        EXPECT_EQ(value, tsfile_get_thread_count()) << "value=" << value;
    }
}
