#include <gtest/gtest.h>

#include <cstdint>
#include <limits>

#include "cwrapper/tsfile_cwrapper.h"
#include "utils/errno_define.h"

TEST(Rn177CapiExtTest, MisuseAndBounds) {
  ASSERT_EQ(common::E_OK, tsfile_set_thread_count(3));
  const int32_t invalid[] = {
      std::numeric_limits<int32_t>::min(),
      std::numeric_limits<int32_t>::max(),
      0,
      -1,
      65,
      100000,
  };
  for (int32_t value : invalid) {
    EXPECT_EQ(common::E_INVALID_ARG, tsfile_set_thread_count(value))
        << "value=" << value;
    EXPECT_EQ(3, tsfile_get_thread_count()) << "value=" << value;
  }
  for (int32_t value : {1, 64}) {
    EXPECT_EQ(common::E_OK, tsfile_set_thread_count(value));
    EXPECT_EQ(value, tsfile_get_thread_count());
    EXPECT_EQ(common::E_OK, tsfile_set_thread_count(value));
    EXPECT_EQ(value, tsfile_get_thread_count());
  }

  EXPECT_EQ(common::E_OK, tsfile_set_parallel_read_enabled(2));
  EXPECT_EQ(1, tsfile_get_parallel_read_enabled());
  EXPECT_EQ(common::E_OK, tsfile_set_parallel_read_enabled(-1));
  EXPECT_EQ(1, tsfile_get_parallel_read_enabled());
  EXPECT_EQ(common::E_OK, tsfile_set_parallel_read_enabled(0));
  EXPECT_EQ(0, tsfile_get_parallel_read_enabled());
  EXPECT_EQ(common::E_OK, tsfile_set_parallel_read_enabled(1));
  EXPECT_EQ(1, tsfile_get_parallel_read_enabled());

  EXPECT_EQ(common::E_OK, tsfile_set_parallel_write_enabled(2));
  EXPECT_EQ(1, tsfile_get_parallel_write_enabled());
  EXPECT_EQ(common::E_OK, tsfile_set_parallel_write_enabled(0));
  EXPECT_EQ(0, tsfile_get_parallel_write_enabled());
  EXPECT_EQ(common::E_OK, tsfile_set_parallel_write_enabled(1));
  EXPECT_EQ(common::E_OK, tsfile_set_thread_count(6));
}
