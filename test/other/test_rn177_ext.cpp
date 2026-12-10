#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#include "common/db_common.h"
#include "common/global.h"
#include "common/schema.h"
#include "common/tablet.h"
#include "reader/result_set.h"
#include "reader/tsfile_reader.h"
#include "writer/tsfile_writer.h"

using namespace storage;
using namespace common;

namespace {

bool FilesEqual(const std::string& a, const std::string& b) {
  std::ifstream fa(a, std::ios::binary);
  std::ifstream fb(b, std::ios::binary);
  if (!fa.is_open() || !fb.is_open()) return false;
  char ba[1 << 16];
  char bb[1 << 16];
  while (true) {
    fa.read(ba, sizeof(ba));
    fb.read(bb, sizeof(bb));
    const std::streamsize na = fa.gcount();
    const std::streamsize nb = fb.gcount();
    if (na != nb) return false;
    if (na == 0) break;
    if (std::memcmp(ba, bb, static_cast<size_t>(na)) != 0) return false;
  }
  return true;
}

void WriteTreeFile(const std::string& path, const std::string& device,
                   int64_t rows) {
  unlink(path.c_str());
  TsFileWriter writer;
  ASSERT_EQ(common::E_OK, writer.open(path.c_str(),
                                      O_RDWR | O_CREAT | O_TRUNC, 0666));
  ASSERT_EQ(common::E_OK,
            writer.register_timeseries(
                device, MeasurementSchema("v0", INT64, PLAIN, UNCOMPRESSED)));
  ASSERT_EQ(common::E_OK,
            writer.register_timeseries(
                device, MeasurementSchema("v1", INT64, PLAIN, UNCOMPRESSED)));
  for (int64_t r = 0; r < rows; ++r) {
    TsRecord record(r, device);
    record.add_point("v0", static_cast<int64_t>(r * 3 - 150000));
    record.add_point("v1", static_cast<int64_t>(r * 5 - 250000));
    ASSERT_EQ(common::E_OK, writer.write_record(record));
  }
  ASSERT_EQ(common::E_OK, writer.close());
}

bool ReadTreeFile(const std::string& path, const std::string& device,
                  int64_t rows) {
  TsFileReader reader;
  if (reader.open(path.c_str()) != common::E_OK) return false;
  ResultSet* result = nullptr;
  std::vector<std::string> paths = {device + ".v0", device + ".v1"};
  if (reader.query(paths, 0, rows, result) != common::E_OK || result == nullptr) {
    reader.close();
    return false;
  }
  int64_t seen = 0;
  bool ok = true;
  bool has_next = false;
  while (result->next(has_next) == common::E_OK && has_next) {
    const int64_t v0 = result->get_int64_at(2);
    const int64_t v1 = result->get_int64_at(3);
    if (v0 != seen * 3 - 150000 || v1 != seen * 5 - 250000) {
      printf("read mismatch at %lld: v0=%lld v1=%lld expected=(%lld,%lld)\n",
             static_cast<long long>(seen), static_cast<long long>(v0),
             static_cast<long long>(v1),
             static_cast<long long>(seen * 3 - 150000),
             static_cast<long long>(seen * 5 - 250000));
      ok = false;
      break;
    }
    ++seen;
  }
  if (seen != rows) {
    printf("read row count mismatch: seen=%lld expected=%lld\n",
           static_cast<long long>(seen), static_cast<long long>(rows));
  }
  reader.destroy_query_data_set(result);
  reader.close();
  return ok && seen == rows;
}

}  // namespace

class Rn177ExtTest : public ::testing::Test {
 protected:
  void SetUp() override { storage::libtsfile_init(); }
};

TEST_F(Rn177ExtTest, TablePerColumnEncodingCompression) {
  const int rows = 1000;
  const std::string table = "rn177enc";
  std::vector<std::string> names;
  std::vector<TSDataType> types;
  std::vector<ColumnCategory> categories;
  std::vector<common::ColumnSchema> columns;

  auto add = [&](const std::string& name, TSDataType type,
                 CompressionType compression, TSEncoding encoding,
                 ColumnCategory category) {
    names.push_back(name);
    types.push_back(type);
    categories.push_back(category);
    columns.emplace_back(name, type, compression, encoding, category);
  };

  const CompressionType compressors[] = {UNCOMPRESSED, SNAPPY, GZIP,
                                         LZ4,          ZSTD,   LZO};
  int cidx = 0;
  add("time", TIMESTAMP, UNCOMPRESSED, PLAIN, ColumnCategory::TIME);
  for (int i = 0; i < 10; ++i) {
    add("tag_" + std::to_string(i), STRING, compressors[cidx++ % 6],
        (i % 2 == 0) ? PLAIN : DICTIONARY, ColumnCategory::TAG);
  }
  const TSEncoding int_enc[] = {RLE, TS_2DIFF, GORILLA, CHIMP};
  const TSEncoding float_enc[] = {PLAIN, RLE, TS_2DIFF, GORILLA};
  for (int i = 0; i < 4; ++i) {
    add("f_i32_" + std::to_string(i), INT32, compressors[cidx++ % 6],
        int_enc[i], ColumnCategory::FIELD);
  }
  for (int i = 0; i < 4; ++i) {
    add("f_i64_" + std::to_string(i), INT64, compressors[cidx++ % 6],
        int_enc[i], ColumnCategory::FIELD);
  }
  for (int i = 0; i < 4; ++i) {
    add("f_f32_" + std::to_string(i), FLOAT, compressors[cidx++ % 6],
        float_enc[i], ColumnCategory::FIELD);
  }
  for (int i = 0; i < 4; ++i) {
    add("f_f64_" + std::to_string(i), DOUBLE, compressors[cidx++ % 6],
        float_enc[i], ColumnCategory::FIELD);
  }
  add("f_bool_0", BOOLEAN, compressors[cidx++ % 6], PLAIN,
      ColumnCategory::FIELD);
  add("f_bool_1", BOOLEAN, compressors[cidx++ % 6], RLE,
      ColumnCategory::FIELD);
  add("f_str_0", STRING, compressors[cidx++ % 6], PLAIN,
      ColumnCategory::FIELD);
  add("f_str_1", STRING, compressors[cidx++ % 6], DICTIONARY,
      ColumnCategory::FIELD);

  auto schema = std::make_shared<TableSchema>(table, columns);
  std::vector<std::string> paths = {
      "/tmp/rn177_table_enc_on.tsfile", "/tmp/rn177_table_enc_off.tsfile"};
  for (int mode = 0; mode < 2; ++mode) {
    common::set_parallel_write_enabled(mode == 0);
    unlink(paths[mode].c_str());
    TsFileWriter writer;
    ASSERT_EQ(common::E_OK, writer.open(paths[mode].c_str(),
                                        O_RDWR | O_CREAT | O_TRUNC, 0666));
    ASSERT_EQ(common::E_OK, writer.register_table(schema));
    Tablet tablet(table, names, types, categories, rows);
    for (int r = 0; r < rows; ++r) {
      tablet.add_timestamp(r, r);
      tablet.add_value(r, "tag_0", "tag");
      tablet.add_value(r, "tag_1", "tag");
      for (int i = 0; i < 4; ++i) {
        tablet.add_value(r, "f_i32_" + std::to_string(i),
                         static_cast<int32_t>(r * 7 - 3000));
        tablet.add_value(r, "f_i64_" + std::to_string(i),
                         static_cast<int64_t>(r * 11 - 500000));
        tablet.add_value(r, "f_f32_" + std::to_string(i),
                         static_cast<float>((r % 200) * 0.25 - 25.0));
        tablet.add_value(r, "f_f64_" + std::to_string(i),
                         static_cast<double>((r % 200) * 0.5 - 50.0));
      }
      tablet.add_value(r, "f_bool_0", (r % 2) == 0);
      tablet.add_value(r, "f_bool_1", (r % 3) == 0);
      tablet.add_value(r, "f_str_0", "value");
      tablet.add_value(r, "f_str_1", "value");
    }
    ASSERT_EQ(common::E_OK, writer.write_table(tablet));
    ASSERT_EQ(common::E_OK, writer.flush());
    ASSERT_EQ(common::E_OK, writer.close());
  }
  common::set_parallel_write_enabled(true);
  ASSERT_TRUE(FilesEqual(paths[0], paths[1]));

  TsFileReader reader;
  ASSERT_EQ(common::E_OK, reader.open(paths[0].c_str()));
  ResultSet* result = nullptr;
  std::vector<std::string> selected = {
      "f_i32_0", "f_i64_0", "f_f32_0", "f_f64_0",
      "f_bool_0", "f_str_0", "tag_0"};
  ASSERT_EQ(common::E_OK, reader.queryByRow(table, selected, 0, -1, result));
  ASSERT_NE(nullptr, result);
  int seen = 0;
  bool has_next = false;
  while (result->next(has_next) == common::E_OK && has_next) {
    EXPECT_EQ(static_cast<int32_t>(seen * 7 - 3000), result->get_int32_at(2));
    EXPECT_EQ(static_cast<int64_t>(seen * 11 - 500000), result->get_int64_at(3));
    EXPECT_FLOAT_EQ(static_cast<float>((seen % 200) * 0.25 - 25.0),
                    result->get_float_at(4));
    EXPECT_DOUBLE_EQ(static_cast<double>((seen % 200) * 0.5 - 50.0),
                     result->get_double_at(5));
    EXPECT_EQ((seen % 2) == 0, result->get_bool_at(6));
    EXPECT_TRUE(common::String("value") ==
                *result->get_value<common::String*>(7));
    EXPECT_TRUE(common::String("tag") ==
                *result->get_value<common::String*>(8));
    ++seen;
  }
  reader.destroy_query_data_set(result);
  reader.close();
  EXPECT_EQ(rows, seen);
}

TEST_F(Rn177ExtTest, ConcurrentWritersProduceSerialBytes) {
  const int64_t rows = 100000;
  const int threads = 4;
  std::vector<std::string> devices;
  std::vector<std::string> serial_paths;
  std::vector<std::string> concurrent_paths;
  for (int i = 0; i < threads; ++i) {
    devices.push_back("root.conc.s" + std::to_string(i));
    serial_paths.push_back("/tmp/rn177_conc_serial_" + std::to_string(i) +
                           ".tsfile");
    concurrent_paths.push_back("/tmp/rn177_conc_parallel_" +
                               std::to_string(i) + ".tsfile");
  }
  common::set_parallel_write_enabled(false);
  for (int i = 0; i < threads; ++i) {
    WriteTreeFile(serial_paths[i], devices[i], rows);
  }
  common::set_parallel_write_enabled(true);
  std::vector<std::thread> workers;
  for (int i = 0; i < threads; ++i) {
    workers.emplace_back([&, i]() {
      WriteTreeFile(concurrent_paths[i], devices[i], rows);
    });
  }
  for (auto& worker : workers) worker.join();
  common::set_parallel_write_enabled(true);
  for (int i = 0; i < threads; ++i) {
    EXPECT_TRUE(FilesEqual(serial_paths[i], concurrent_paths[i])) << i;
  }
}

TEST_F(Rn177ExtTest, ConcurrentReadersMatchSource) {
  const int64_t rows = 100000;
  const int threads = 4;
  std::vector<std::string> devices;
  std::vector<std::string> paths;
  common::set_parallel_write_enabled(true);
  for (int i = 0; i < threads; ++i) {
    devices.push_back("root.conc.r" + std::to_string(i));
    paths.push_back("/tmp/rn177_conc_read_" + std::to_string(i) + ".tsfile");
    WriteTreeFile(paths[i], devices[i], rows);
  }
  common::set_parallel_read_enabled(true);
  for (int round = 0; round < 5; ++round) {
    std::atomic<int> failures{0};
    std::vector<std::thread> readers;
    for (int i = 0; i < threads; ++i) {
      readers.emplace_back([&, i]() {
        if (!ReadTreeFile(paths[i], devices[i], rows)) {
          failures.fetch_add(1);
        }
      });
    }
    for (auto& reader : readers) reader.join();
    EXPECT_EQ(0, failures.load()) << "round=" << round;
  }
  common::set_parallel_read_enabled(true);
}

TEST_F(Rn177ExtTest, WriterAndReadersOnDifferentFiles) {
  const int64_t rows = 100000;
  const int threads = 4;
  std::vector<std::string> devices;
  std::vector<std::string> paths;
  for (int i = 0; i < threads; ++i) {
    devices.push_back("root.conc.w" + std::to_string(i));
    paths.push_back("/tmp/rn177_conc_mix_" + std::to_string(i) + ".tsfile");
    WriteTreeFile(paths[i], devices[i], rows);
  }
  common::set_parallel_write_enabled(true);
  common::set_parallel_read_enabled(true);
  std::atomic<int> failures{0};
  std::thread writer([&]() {
    WriteTreeFile("/tmp/rn177_conc_mix_new.tsfile", "root.conc.wnew", rows);
  });
  std::vector<std::thread> readers;
  for (int i = 0; i < threads; ++i) {
    readers.emplace_back([&, i]() {
      if (!ReadTreeFile(paths[i], devices[i], rows)) {
        failures.fetch_add(1);
      }
    });
  }
  writer.join();
  for (auto& reader : readers) reader.join();
  EXPECT_EQ(0, failures.load());
  EXPECT_TRUE(ReadTreeFile("/tmp/rn177_conc_mix_new.tsfile", "root.conc.wnew",
                           rows));
}

TEST_F(Rn177ExtTest, ThreadCountBoundsUnderConcurrentRead) {
  const int64_t rows = 20000;
  const int threads = 4;
  std::vector<std::string> devices;
  std::vector<std::string> paths;
  common::set_parallel_write_enabled(true);
  for (int i = 0; i < threads; ++i) {
    devices.push_back("root.conc.t" + std::to_string(i));
    paths.push_back("/tmp/rn177_conc_tc_" + std::to_string(i) + ".tsfile");
    WriteTreeFile(paths[i], devices[i], rows);
  }
  for (int count : {1, 6, 64}) {
    ASSERT_EQ(common::E_OK, common::set_thread_count(count));
    std::atomic<int> failures{0};
    std::vector<std::thread> readers;
    for (int i = 0; i < threads; ++i) {
      readers.emplace_back([&, i]() {
        if (!ReadTreeFile(paths[i], devices[i], rows)) {
          failures.fetch_add(1);
        }
      });
    }
    for (auto& reader : readers) reader.join();
    EXPECT_EQ(0, failures.load()) << "thread_count=" << count;
  }
  ASSERT_EQ(common::E_OK, common::set_thread_count(6));
}

TEST_F(Rn177ExtTest, IndependentConcurrencyWithParallelOff) {
  const int64_t rows = 100000;
  const int threads = 4;
  std::vector<std::string> devices;
  std::vector<std::string> serial_paths;
  std::vector<std::string> concurrent_paths;
  for (int i = 0; i < threads; ++i) {
    devices.push_back("root.conc.off" + std::to_string(i));
    serial_paths.push_back("/tmp/rn177_off_serial_" + std::to_string(i) +
                           ".tsfile");
    concurrent_paths.push_back("/tmp/rn177_off_parallel_" +
                               std::to_string(i) + ".tsfile");
  }

  // Parallel write disabled for both the serial baseline and the concurrent run.
  common::set_parallel_write_enabled(false);
  for (int i = 0; i < threads; ++i) {
    WriteTreeFile(serial_paths[i], devices[i], rows);
  }
  std::vector<std::thread> workers;
  for (int i = 0; i < threads; ++i) {
    workers.emplace_back([&, i]() {
      WriteTreeFile(concurrent_paths[i], devices[i], rows);
    });
  }
  for (auto& worker : workers) worker.join();
  common::set_parallel_write_enabled(true);
  for (int i = 0; i < threads; ++i) {
    EXPECT_TRUE(FilesEqual(serial_paths[i], concurrent_paths[i])) << i;
  }

  // Parallel read disabled; concurrency is provided by the caller's threads.
  common::set_parallel_read_enabled(false);
  for (int count : {1, 6}) {
    ASSERT_EQ(common::E_OK, common::set_thread_count(count));
    std::atomic<int> failures{0};
    std::vector<std::thread> readers;
    for (int i = 0; i < threads; ++i) {
      readers.emplace_back([&, i]() {
        if (!ReadTreeFile(concurrent_paths[i], devices[i], rows)) {
          failures.fetch_add(1);
        }
      });
    }
    for (auto& reader : readers) reader.join();
    EXPECT_EQ(0, failures.load()) << "thread_count=" << count;
  }
  common::set_parallel_read_enabled(true);
  ASSERT_EQ(common::E_OK, common::set_thread_count(6));
}
