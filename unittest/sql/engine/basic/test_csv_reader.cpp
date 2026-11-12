// Copyright (c) 2025 OceanBase. Apache-2.0.
#include <gtest/gtest.h>
#include <fstream>
#include <limits>
#include <cmath>
#include <cfenv>
#include <algorithm>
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
  EXPECT_EQ(opts.path, decoded.path); ASSERT_EQ(2, decoded.columns.size()); EXPECT_EQ("b", decoded.columns[1].name); EXPECT_EQ(5, decoded.columns[1].max_length);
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


TEST(FileInferenceTest, strict_tokens_and_integer_boundaries) {
  const std::pair<const char *, FileColumnType> examples[] = {
    {"true", FileColumnType::BOOLEAN}, {"FALSE", FileColumnType::BOOLEAN}, {"TrUe", FileColumnType::BOOLEAN},
    {"0", FileColumnType::BIGINT}, {"-0", FileColumnType::BIGINT}, {"+001", FileColumnType::BIGINT},
    {"9223372036854775807", FileColumnType::BIGINT}, {"-9223372036854775808", FileColumnType::BIGINT},
    {"9223372036854775808", FileColumnType::VARCHAR}, {"-9223372036854775809", FileColumnType::VARCHAR},
    {"18446744073709551615", FileColumnType::VARCHAR}, {"9999999999999999999999999999999999999", FileColumnType::VARCHAR},
    {"1.5", FileColumnType::DOUBLE}, {".5", FileColumnType::DOUBLE}, {"1.", FileColumnType::DOUBLE},
    {"+1e2", FileColumnType::DOUBLE}, {"-2.5E-3", FileColumnType::DOUBLE}, {"-0.0", FileColumnType::DOUBLE},
    {"", FileColumnType::VARCHAR}, {"NULL", FileColumnType::VARCHAR}, {"null", FileColumnType::VARCHAR},
    {"+", FileColumnType::VARCHAR}, {"-", FileColumnType::VARCHAR}, {".", FileColumnType::VARCHAR},
    {"1e", FileColumnType::VARCHAR}, {"1e+", FileColumnType::VARCHAR}, {"1e-", FileColumnType::VARCHAR},
    {" 1", FileColumnType::VARCHAR}, {"1 ", FileColumnType::VARCHAR}, {"\t1", FileColumnType::VARCHAR},
    {"true ", FileColumnType::VARCHAR}, {"0x10", FileColumnType::VARCHAR}, {"0x1p2", FileColumnType::VARCHAR},
    {"NaN", FileColumnType::VARCHAR}, {"-nan", FileColumnType::VARCHAR}, {"Inf", FileColumnType::VARCHAR},
    {"-Infinity", FileColumnType::VARCHAR}, {"1,5", FileColumnType::VARCHAR}, {"１２", FileColumnType::VARCHAR},
    {"1.2.3", FileColumnType::VARCHAR}, {"1f", FileColumnType::VARCHAR}, {"1_000", FileColumnType::VARCHAR}
  };
  for (const auto &example : examples) { EXPECT_EQ(example.second, FileScanReader::classify(example.first)) << example.first; }
  EXPECT_EQ(FileColumnType::VARCHAR, FileScanReader::classify(std::string("1\0suffix", 8)));
  EXPECT_EQ(FileColumnType::VARCHAR, FileScanReader::classify(std::string("true\0", 5)));
  int64_t integer = 0;
  ASSERT_TRUE(FileScanReader::parse_int64("-9223372036854775808", integer));
  EXPECT_EQ(std::numeric_limits<int64_t>::min(), integer);
  ASSERT_TRUE(FileScanReader::parse_int64("+9223372036854775807", integer));
  EXPECT_EQ(std::numeric_limits<int64_t>::max(), integer);
}

TEST(FileInferenceTest, floating_point_range_and_rounding) {
  const std::pair<const char *, double> examples[] = {
    {"1.7976931348623157e308", std::numeric_limits<double>::max()},
    {"-1.7976931348623157e308", -std::numeric_limits<double>::max()},
    {"2.2250738585072014e-308", std::numeric_limits<double>::min()},
    {"4.9406564584124654e-324", std::numeric_limits<double>::denorm_min()},
    {"1.0000000000000002", std::nextafter(1.0, 2.0)},
    {"+1.25e2", 125.0}, {".5", 0.5}, {"1.", 1.0}, {"-0.0", -0.0}
  };
  struct RestoreRounding { int mode = std::fegetround(); ~RestoreRounding() { std::fesetround(mode); } } restore;
  for (int mode : {FE_TONEAREST, FE_DOWNWARD, FE_UPWARD, FE_TOWARDZERO}) {
    ASSERT_EQ(0, std::fesetround(mode));
    for (const auto &example : examples) {
      double parsed = 1;
      ASSERT_TRUE(FileScanReader::parse_double(example.first, parsed)) << example.first;
      EXPECT_EQ(example.second, parsed) << example.first << ": rounding=" << mode;
      if (parsed == 0) { EXPECT_EQ(std::signbit(example.second), std::signbit(parsed)); }
      EXPECT_EQ(FileColumnType::DOUBLE, FileScanReader::classify(example.first));
    }
  }
  for (const auto *text : {"1e309", "-1e309", "1e-9999", "-1e-9999"}) {
    EXPECT_EQ(FileColumnType::VARCHAR, FileScanReader::classify(text));
  }
}

TEST(FileInferenceTest, gregorian_dates_and_microsecond_datetimes) {
  for (const auto *text : {"0001-01-01", "9999-12-31", "2000-02-29", "2024-02-29"}) {
    EXPECT_EQ(FileColumnType::DATE, FileScanReader::classify(text)) << text;
  }
  for (const auto *text : {"2024-02-29 23:59:59", "2024-02-29T00:00:00", "2024-02-29 00:00:00.1", "2024-02-29T23:59:59.123456"}) {
    EXPECT_EQ(FileColumnType::DATETIME, FileScanReader::classify(text)) << text;
  }
  for (const auto *text : {"0000-01-01", "1900-02-29", "2100-02-29", "2023-02-29", "2024-04-31", "2024-00-01", "2024-13-01", "2024-01-00", "2024-1-01", "24-01-01", "2024-01-01 24:00:00", "2024-01-01 00:60:00", "2024-01-01 00:00:60", "2024-01-01 00:00:00.", "2024-01-01 00:00:00.1234567", "2024-01-01T00:00:00Z", "2024-01-01 00:00:00+08:00"}) {
    EXPECT_EQ(FileColumnType::VARCHAR, FileScanReader::classify(text)) << text;
  }
}

TEST(FileInferenceTest, widening_is_commutative_associative_and_idempotent) {
  using T = FileColumnType;
  const T n = T::NULL_VALUE, i = T::BIGINT, d = T::DOUBLE, b = T::BOOLEAN, s = T::VARCHAR, a = T::DATE, t = T::DATETIME;
  const T types[] = {n,i,d,b,s,a,t};
  const T expected[7][7] = {
    {n,i,d,b,s,a,t}, {i,i,d,i,s,s,s}, {d,d,d,d,s,s,s}, {b,i,d,b,s,s,s},
    {s,s,s,s,s,s,s}, {a,s,s,s,s,a,t}, {t,s,s,s,s,t,t}
  };
  for (int x = 0; x < 7; ++x) {
    EXPECT_EQ(types[x], FileScanReader::widen(types[x], types[x]));
    for (int y = 0; y < 7; ++y) {
      EXPECT_EQ(expected[x][y], FileScanReader::widen(types[x], types[y]));
      EXPECT_EQ(FileScanReader::widen(types[x], types[y]), FileScanReader::widen(types[y], types[x]));
      for (int z = 0; z < 7; ++z) {
        EXPECT_EQ(FileScanReader::widen(FileScanReader::widen(types[x], types[y]), types[z]),
                  FileScanReader::widen(types[x], FileScanReader::widen(types[y], types[z])));
      }
    }
  }
}

TEST_F(CsvReaderTest, all_null_empty_and_quoted_null_have_distinct_schemas) {
  auto opts = input("allnull,emptytext,literalnull,numeric\nNULL,\"\",\"NULL\",1\n,,,2\n");
  ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts)); ASSERT_EQ(4, opts.columns.size());
  EXPECT_EQ(FileColumnType::NULL_VALUE, opts.columns[0].type); EXPECT_TRUE(opts.columns[0].nullable);
  EXPECT_EQ(FileColumnType::VARCHAR, opts.columns[1].type); EXPECT_TRUE(opts.columns[1].nullable);
  EXPECT_EQ(FileColumnType::VARCHAR, opts.columns[2].type); EXPECT_TRUE(opts.columns[2].nullable);
  EXPECT_EQ(FileColumnType::BIGINT, opts.columns[3].type); EXPECT_FALSE(opts.columns[3].nullable);
  opts = input("a,b\n"); ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
  for (const auto &column : opts.columns) { EXPECT_EQ(FileColumnType::NULL_VALUE, column.type); EXPECT_TRUE(column.nullable); }
}

TEST_F(CsvReaderTest, row_permutations_do_not_change_schema) {
  std::vector<std::string> rows = {"true,2024-02-29,NULL,9223372036854775808\n", "2,2024-03-01 01:02:03.123,NULL,1\n", "3.5,2024-03-02T03:04:05.123456,NULL,2.5\n"};
  std::sort(rows.begin(), rows.end());
  do {
    auto opts = input("number,moment,missing,overflow\n" + rows[0] + rows[1] + rows[2]);
    ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
    EXPECT_EQ(FileColumnType::DOUBLE, opts.columns[0].type);
    EXPECT_EQ(FileColumnType::DATETIME, opts.columns[1].type); EXPECT_EQ(6, opts.columns[1].fractional_scale);
    EXPECT_EQ(FileColumnType::NULL_VALUE, opts.columns[2].type);
    EXPECT_EQ(FileColumnType::VARCHAR, opts.columns[3].type);
    ObArenaAllocator alloc; ObString encoded; FileScanOptions decoded;
    ASSERT_EQ(OB_SUCCESS, FileScanReader::encode(opts, alloc, encoded));
    ASSERT_EQ(OB_SUCCESS, FileScanReader::decode(encoded, decoded));
    EXPECT_EQ(6, decoded.columns[1].fractional_scale); EXPECT_TRUE(decoded.columns[2].nullable);
  } while (std::next_permutation(rows.begin(), rows.end()));
}

TEST_F(CsvReaderTest, inference_uses_the_entire_file) {
  std::string rows = "value\n";
  for (int i = 0; i < 1001; ++i) { rows += "1\n"; }
  auto opts = input(rows + "2.5\n"); ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
  EXPECT_EQ(FileColumnType::DOUBLE, opts.columns[0].type);
  opts = input(rows + "late-text\n"); ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
  EXPECT_EQ(FileColumnType::VARCHAR, opts.columns[0].type);
}


TEST_F(CsvReaderTest, repeated_inference_rebuilds_schema_and_fingerprint) {
  auto opts = input("value\n1\n"); ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
  EXPECT_EQ(FileColumnType::BIGINT, opts.columns[0].type);
  const auto previous = opts.fingerprint;
  std::ofstream out(opts.path); out << "value\nlonger-text\n"; out.close();
  ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts)); ASSERT_EQ(1, opts.columns.size());
  EXPECT_EQ(FileColumnType::VARCHAR, opts.columns[0].type);
  EXPECT_EQ(11, opts.columns[0].max_length); EXPECT_NE(previous, opts.fingerprint);
  ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(opts));
  EXPECT_EQ(FileColumnType::VARCHAR, opts.columns[0].type); EXPECT_EQ(11, opts.columns[0].max_length);
}
