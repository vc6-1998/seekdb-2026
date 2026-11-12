// Copyright (c) 2025 OceanBase. Apache-2.0.
#include <gtest/gtest.h>
#include <fstream>
#include <unistd.h>
#include "sql/engine/basic/ob_file_scan_utils.h"
#include "sql/parser/ob_parser.h"
#include "share/system_variable/ob_system_variable_init.h"
#include "share/system_variable/ob_sys_var_meta.h"
using namespace oceanbase::common;
using namespace oceanbase::sql;

class CsvReaderTest : public ::testing::Test {
protected:
  std::string dir;
  void SetUp() override {
    char pattern[] = "/tmp/seekdb-csv-test-XXXXXX";
    char *created = ::mkdtemp(pattern);
    ASSERT_NE(nullptr, created); dir = created;
  }
  void TearDown() override { ::unlink((dir + "/input.csv").c_str()); ::rmdir(dir.c_str()); }
  FileScanOptions input(const std::string &bytes, bool header = true) {
    std::ofstream out(dir + "/input.csv", std::ios::binary); out.write(bytes.data(), bytes.size()); out.close();
    FileScanOptions opts; opts.path = dir + "/input.csv"; opts.header = header; opts.null_string = "NULL";
    return opts;
  }
};

TEST_F(CsvReaderTest, quoted_delimiters_multiline_and_nulls) {
  auto opts = input("id,text,empty,nullvalue\r\n1,\"a,b\r\nc\",\"\",NULL\r\n2,\"say \"\"hi\"\"\",,\"NULL\"");
  ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS, reader.open(opts));
  std::vector<FileCell> row;
  ASSERT_EQ(OB_SUCCESS, reader.next(row)); ASSERT_EQ(4, row.size());
  EXPECT_EQ("a,b\r\nc", row[1].text); EXPECT_FALSE(row[2].is_null); EXPECT_TRUE(row[3].is_null);
  ASSERT_EQ(OB_SUCCESS, reader.next(row)); EXPECT_EQ("say \"hi\"", row[1].text);
  EXPECT_TRUE(row[2].is_null); EXPECT_FALSE(row[3].is_null); EXPECT_EQ("NULL", row[3].text);
  EXPECT_EQ(OB_ITER_END, reader.next(row));
}

TEST_F(CsvReaderTest, custom_quote_and_escape) {
  auto opts = input("id|text\n1|'it\\'s|ok'\n2|'slash\\\\x'");
  opts.delimiter = '|'; opts.quote = '\''; opts.escape = '\\';
  ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS, reader.open(opts)); std::vector<FileCell> row;
  ASSERT_EQ(OB_SUCCESS, reader.next(row)); EXPECT_EQ("it's|ok", row[1].text);
  ASSERT_EQ(OB_SUCCESS, reader.next(row)); EXPECT_EQ("slash\\x", row[1].text);
}

TEST_F(CsvReaderTest, bom_without_header_and_duplicate_headers) {
  auto opts = input("\xef\xbb\xbf" "1,中文\n2,abc", false);
  ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts)); EXPECT_EQ("column1", opts.columns[0].name);
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS, reader.open(opts)); std::vector<FileCell> row;
  ASSERT_EQ(OB_SUCCESS, reader.next(row)); EXPECT_EQ("1", row[0].text); EXPECT_EQ("中文", row[1].text);
  opts = input("id,id,ID__2,\n1,2,3,4\n");
  ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
  EXPECT_EQ("id", opts.columns[0].name); EXPECT_EQ("id__2", opts.columns[1].name);
  EXPECT_EQ("ID__2__2", opts.columns[2].name); EXPECT_EQ("column4", opts.columns[3].name);
}

TEST_F(CsvReaderTest, header_only_and_empty_input) {
  auto opts = input("a,b\n"); ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS, reader.open(opts)); std::vector<FileCell> row;
  EXPECT_EQ(OB_ITER_END, reader.next(row));
  opts = input(""); EXPECT_NE(OB_SUCCESS, FileScanReader::infer(opts));
}

TEST_F(CsvReaderTest, rejects_malformed_rows_and_invalid_utf8) {
  for (const std::string &bytes : {"a,b\n1\n", "a,b\n1,2,3\n", "a\n\"unterminated", "a\n\"ok\"x\n", "a\na\"b\n", "a\n\xff\n"}) {
    auto opts = input(bytes); EXPECT_NE(OB_SUCCESS, FileScanReader::infer(opts)) << bytes;
  }
  auto opts = input(std::string("a\0b\n1\n", 6)); EXPECT_NE(OB_SUCCESS, FileScanReader::infer(opts));
}

TEST_F(CsvReaderTest, invalid_options_and_limits) {
  auto opts = input("a\n1\n"); opts.delimiter = '"';
  EXPECT_NE(OB_SUCCESS, FileScanReader::infer(opts));
  opts = input("a\n" + std::string(16 * 1024 * 1024 + 1, 'x'));
  EXPECT_EQ(OB_SIZE_OVERFLOW, FileScanReader::infer(opts));
  std::string wide; for (int i = 0; i < 1025; ++i) { wide += i == 0 ? "a" : ",a"; }
  opts = input(wide); EXPECT_EQ(OB_SIZE_OVERFLOW, FileScanReader::infer(opts));
}

TEST_F(CsvReaderTest, batches_and_rescan_preserve_every_row) {
  std::string bytes = "id,text\n";
  for (int i = 0; i < 1003; ++i) { bytes += std::to_string(i) + ",value-" + std::to_string(i) + "\n"; }
  auto opts = input(bytes); ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS, reader.open(opts));
  for (int scan = 0; scan < 2; ++scan) {
    int expected = 0, batches = 0, ret; std::vector<std::vector<FileCell>> rows;
    while ((ret = reader.next_batch(rows, 37)) == OB_SUCCESS) {
      EXPECT_LE(rows.size(), 37); ++batches;
      for (const auto &row : rows) {
        EXPECT_EQ(std::to_string(expected), row[0].text);
        EXPECT_EQ("value-" + std::to_string(expected++), row[1].text);
      }
    }
    EXPECT_EQ(OB_ITER_END, ret); EXPECT_EQ(1003, expected); EXPECT_EQ(28, batches);
    ASSERT_EQ(OB_SUCCESS, reader.rescan());
  }
}

TEST_F(CsvReaderTest, batch_byte_limit_and_record_lifetime) {
  auto opts = input("id,text\n" + std::string("1,\"") + std::string(3 * 1024 * 1024, 'a') + "\"\n2,\"" + std::string(3 * 1024 * 1024, 'b') + "\"\n3,c\n");
  ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS, reader.open(opts)); std::vector<std::vector<FileCell>> rows;
  ASSERT_EQ(OB_SUCCESS, reader.next_batch(rows)); ASSERT_EQ(2, rows.size());
  EXPECT_EQ('a', rows[0][1].text.back()); EXPECT_EQ('b', rows[1][1].text.back());
  ASSERT_EQ(OB_SUCCESS, reader.next_batch(rows)); ASSERT_EQ(1, rows.size()); EXPECT_EQ("c", rows[0][1].text);
  EXPECT_EQ(OB_ITER_END, reader.next_batch(rows));
}

TEST_F(CsvReaderTest, detects_change_between_inference_and_open_and_during_scan) {
  auto opts = input("a\n1\n"); ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS, reader.open(opts));
  std::ofstream out(opts.path, std::ios::app); out << "2\n"; out.close();
  std::vector<FileCell> row; EXPECT_EQ(OB_INVALID_DATA, reader.next(row));
  EXPECT_EQ(OB_INVALID_DATA, reader.rescan()); EXPECT_EQ(OB_INVALID_DATA, reader.open(opts));
}

TEST_F(CsvReaderTest, descriptor_roundtrip_and_rejects_truncation) {
  auto opts = input("a,b\n1,hello\n"); ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
  ObArenaAllocator allocator; ObString bytes;
  ASSERT_EQ(OB_SUCCESS, FileScanReader::encode(opts, allocator, bytes));
  FileScanOptions decoded; ASSERT_EQ(OB_SUCCESS, FileScanReader::decode(bytes, decoded));
  EXPECT_EQ(opts.path, decoded.path); ASSERT_EQ(2, decoded.columns.size()); EXPECT_EQ("b", decoded.columns[1].name);
  for (int i = 0; i < bytes.length(); ++i) {
    EXPECT_NE(OB_SUCCESS, FileScanReader::decode(ObString(i, bytes.ptr()), decoded));
  }
}

TEST(CsvParserTest, named_options_aliases_and_ordinary_sql) {
  for (const char *query : {
      "select * from read_csv('/tmp/a.csv')",
      "select * from read_csv('/tmp/a.csv', header=true, sample_size=-1) f",
      "select f.id from read_csv('/tmp/a.csv', delimiter='|', quote='x', escape='y', nullstr='NA') as f",
      "select * from read_csv('/tmp/a.csv', header=false)",
      "select * from real_table where id=1",
      "select concat('a', 'b'), 1 + 2"}) {
    ObArenaAllocator alloc; ObParser parser(alloc, 0); ParseResult result;
    ASSERT_EQ(OB_SUCCESS, parser.parse(ObString::make_string(query), result)) << query;
    parser.free_result(result);
  }
}

TEST(CsvParserTest, rejects_trailing_comma) {
  ObArenaAllocator alloc; ObParser parser(alloc, 0); ParseResult result;
  EXPECT_NE(OB_SUCCESS, parser.parse(ObString::make_string("select * from read_csv('/tmp/a.csv',)"), result));
  parser.free_result(result);
}

TEST(CsvRegistrationTest, all_system_variable_names_and_ids_roundtrip) {
  using namespace oceanbase::share;
  EXPECT_EQ(static_cast<int64_t>(ObSysVarMeta::ALL_SYS_VARS_COUNT), ObSysVariables::get_amount());
  for (int64_t i = 0; i < ObSysVariables::get_amount(); ++i) {
    const auto name = ObSysVariables::get_name(i);
    EXPECT_EQ(ObSysVariables::get_sys_var_id(i), ObSysVarMeta::find_sys_var_id_by_name(name)) << name.ptr();
  }
  EXPECT_EQ(SYS_VAR_ENABLE_FILE_SQL, ObSysVarMeta::find_sys_var_id_by_name(ObString("enable_file_sql")));
}
