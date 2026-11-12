// Copyright (c) 2025 OceanBase. Apache-2.0.
#include <gtest/gtest.h>
#include <fstream>
#include <unistd.h>
#include "sql/engine/basic/ob_file_scan_utils.h"
#include "sql/parser/ob_parser.h"
using namespace oceanbase::common;
using namespace oceanbase::sql;

class JsonlReaderTest : public ::testing::Test {
protected:
  std::string dir;
  void SetUp() override {
    char pattern[] = "/tmp/seekdb-jsonl-test-XXXXXX";
    char *created = ::mkdtemp(pattern); ASSERT_NE(nullptr, created); dir = created;
  }
  void TearDown() override { ::unlink((dir + "/input.jsonl").c_str()); ::rmdir(dir.c_str()); }
  FileScanOptions input(const std::string &bytes) {
    std::ofstream out(dir + "/input.jsonl", std::ios::binary); out.write(bytes.data(), bytes.size()); out.close();
    FileScanOptions options; options.path = dir + "/input.jsonl"; options.format = "json";
    return options;
  }
};

TEST_F(JsonlReaderTest, union_schema_preserves_first_seen_order_and_missing_nulls) {
  auto options = input("{\"id\":1,\"score\":98.5,\"active\":true}\n{\"active\":false,\"id\":2,\"day\":\"2024-02-29\"}\n{\"id\":3,\"score\":90,\"note\":\"ok\"}\n");
  ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(options)); ASSERT_EQ(5, options.columns.size());
  EXPECT_EQ("id", options.columns[0].name); EXPECT_EQ("score", options.columns[1].name);
  EXPECT_EQ("active", options.columns[2].name); EXPECT_EQ("day", options.columns[3].name); EXPECT_EQ("note", options.columns[4].name);
  EXPECT_EQ(FileColumnType::DOUBLE, options.columns[1].type); EXPECT_TRUE(options.columns[1].nullable);
  EXPECT_TRUE(options.columns[2].nullable); EXPECT_TRUE(options.columns[3].nullable); EXPECT_FALSE(options.columns[0].nullable);
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS, reader.open(options)); std::vector<FileCell> row;
  ASSERT_EQ(OB_SUCCESS, reader.next(row)); ASSERT_EQ(5,row.size()); EXPECT_TRUE(row[3].is_null); EXPECT_EQ("98.5", row[1].text);
  ASSERT_EQ(OB_SUCCESS, reader.next(row)); EXPECT_TRUE(row[1].is_null); EXPECT_EQ("2024-02-29", row[3].text);
  ASSERT_EQ(OB_SUCCESS, reader.next(row)); EXPECT_TRUE(row[2].is_null); EXPECT_EQ("ok", row[4].text);
  EXPECT_EQ(OB_ITER_END, reader.next(row));
}

TEST_F(JsonlReaderTest, json_strings_remain_strings_and_dates_keep_precision) {
  auto options = input(R"json({"numeric":"123","boolean":"true","missing":null,"day":"2024-02-29","moment":"2024-02-29T01:02:03.123456"})json");
  ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(options));
  EXPECT_EQ(FileColumnType::VARCHAR, options.columns[0].type); EXPECT_EQ(FileColumnType::VARCHAR, options.columns[1].type);
  EXPECT_EQ(FileColumnType::NULL_VALUE, options.columns[2].type); EXPECT_TRUE(options.columns[2].nullable);
  EXPECT_EQ(FileColumnType::DATE, options.columns[3].type); EXPECT_EQ(FileColumnType::DATETIME, options.columns[4].type);
  EXPECT_EQ(6, options.columns[4].fractional_scale);
  ObArenaAllocator alloc; ObString bytes; FileScanOptions decoded;
  ASSERT_EQ(OB_SUCCESS, FileScanReader::encode(options, alloc, bytes)); ASSERT_EQ(OB_SUCCESS, FileScanReader::decode(bytes, decoded));
  EXPECT_EQ("json", decoded.format); EXPECT_EQ(6, decoded.columns[4].fractional_scale); EXPECT_EQ(3, decoded.columns[0].max_length);
}

TEST_F(JsonlReaderTest, empty_objects_count_as_rows_and_late_fields_are_nullable) {
  auto options = input("{}\n{\"x\":1}\n{}\n{\"late\":\"ok\"}\n");
  ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(options)); ASSERT_EQ(2, options.columns.size());
  EXPECT_TRUE(options.columns[0].nullable); EXPECT_TRUE(options.columns[1].nullable);
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS, reader.open(options)); std::vector<std::vector<FileCell>> rows;
  ASSERT_EQ(OB_SUCCESS, reader.next_batch(rows)); ASSERT_EQ(4, rows.size());
  EXPECT_TRUE(rows[0][0].is_null); EXPECT_EQ("1",rows[1][0].text); EXPECT_TRUE(rows[2][1].is_null); EXPECT_EQ("ok",rows[3][1].text);
  options=input("{}\n{}\n"); ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(options)); EXPECT_TRUE(options.columns.empty());
  ASSERT_EQ(OB_SUCCESS, reader.open(options)); ASSERT_EQ(OB_SUCCESS, reader.next_batch(rows)); EXPECT_EQ(2,rows.size());
}

TEST_F(JsonlReaderTest, unicode_escapes_and_embedded_nul_decode_exactly) {
  auto options = input(R"json({"name":"\u4e2d\u6587\uD83D\uDE00","zero":"a\u0000b","escaped":"\\/\"\b\f\n\r\t"})json");
  ASSERT_EQ(OB_SUCCESS, FileScanReader::infer(options));
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options)); std::vector<FileCell> row;
  ASSERT_EQ(OB_SUCCESS,reader.next(row)); EXPECT_EQ("中文😀",row[0].text);
  EXPECT_EQ(std::string("a\0b",3),row[1].text); EXPECT_EQ(std::string("\\/\"\b\f\n\r\t"),row[2].text);
}

TEST_F(JsonlReaderTest, invalid_strings_unicode_and_duplicate_keys_fail) {
  for (const auto *text : {R"json({"x":"\v"})json",R"json({"x":"\uD800"})json",R"json({"x":"\uDEAD"})json",R"json({"x":"\uD800\u0041"})json",R"json({"a":1,"\u0061":2})json",R"json({"x":1,"x":2})json",R"json({"":1})json",R"json({"\u0000":1})json"}) {
    auto options=input(text); EXPECT_NE(OB_SUCCESS,FileScanReader::infer(options))<<text;
  }
  auto options=input(std::string("{\"x\":\"a")+char(0xff)+"\"}"); EXPECT_NE(OB_SUCCESS,FileScanReader::infer(options));
}

TEST_F(JsonlReaderTest, rejects_bad_json_syntax_and_non_object_roots) {
  for (const auto *text : {"[]","null","42","\"text\"","{\"x\":}","{x:1}","{\"x\":True}","{\"x\":1,}","{\"x\":1}{}","{\"x\":1} trailing","{\"x\":1 /*comment*/}"}) {
    auto options=input(text); EXPECT_NE(OB_SUCCESS,FileScanReader::infer(options))<<text;
  }
  for (const auto *text : {"{\"x\":{}}","{\"x\":[]}","{\"x\":[[[[0]]]]}"}) {
    auto options=input(text); EXPECT_EQ(OB_NOT_SUPPORTED,FileScanReader::infer(options))<<text;
  }
}

TEST_F(JsonlReaderTest, strict_numbers_and_large_numeric_lexemes) {
  for (const auto *text : {"+1","01","-01",".5","1.","NaN","Inf","1e","1e+","--1","0x1"}) {
    auto options=input(std::string("{\"x\":")+text+"}"); EXPECT_NE(OB_SUCCESS,FileScanReader::infer(options))<<text;
  }
  auto options=input("{\"x\":9223372036854775808}\n{\"x\":1e309}\n{\"x\":1e-9999}\n{\"x\":1.0}\n");
  ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options)); EXPECT_EQ(FileColumnType::VARCHAR,options.columns[0].type);
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options)); std::vector<FileCell> row;
  for (const auto *expected : {"9223372036854775808","1e309","1e-9999","1.0"}) {
    ASSERT_EQ(OB_SUCCESS,reader.next(row)); EXPECT_EQ(expected,row[0].text);
  }
}

TEST_F(JsonlReaderTest, sql_identifier_collisions_do_not_silently_merge_fields) {
  for (const auto *text : {"{\"a\":1,\"A\":2}","{\"id\":1}\n{\"ID\":2}","{\"e\":1,\"é\":2}"}) {
    auto options=input(text); EXPECT_NE(OB_SUCCESS,FileScanReader::infer(options))<<text;
  }
}

TEST_F(JsonlReaderTest, bom_blank_lines_crlf_and_last_record) {
  auto options=input("\xef\xbb\xbf\n \t\r\n{\"id\":1}\r\n{\"id\":2}");
  ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options));
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options)); std::vector<FileCell> row;
  ASSERT_EQ(OB_SUCCESS,reader.next(row)); EXPECT_EQ("1",row[0].text);
  ASSERT_EQ(OB_SUCCESS,reader.next(row)); EXPECT_EQ("2",row[0].text); EXPECT_EQ(OB_ITER_END,reader.next(row));
  options=input("\n \t\r\n"); EXPECT_NE(OB_SUCCESS,FileScanReader::infer(options));
}

TEST_F(JsonlReaderTest, batch_boundaries_and_rescan_rebuild_column_lookup) {
  std::string bytes;
  for (int i=0;i<1003;++i) { bytes+="{\"id\":"+std::to_string(i)+",\"value\":\"row-"+std::to_string(i)+"\""+(i==1002?",\"late\":true":"")+"}\n"; }
  auto options=input(bytes); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options)); ASSERT_EQ(3,options.columns.size());
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options));
  for (int scan=0;scan<2;++scan) {
    int expected=0,ret=0; std::vector<std::vector<FileCell>> rows;
    while ((ret=reader.next_batch(rows,37))==OB_SUCCESS) {
      for (const auto &row:rows) {
        EXPECT_EQ(std::to_string(expected),row[0].text); EXPECT_EQ("row-"+std::to_string(expected),row[1].text);
        EXPECT_EQ(expected!=1002,row[2].is_null); ++expected;
      }
    }
    EXPECT_EQ(OB_ITER_END,ret); EXPECT_EQ(1003,expected); ASSERT_EQ(OB_SUCCESS,reader.rescan());
  }
}

TEST_F(JsonlReaderTest, per_record_and_union_schema_limits_are_bounded) {
  auto options=input("{\"x\":\""+std::string(16*1024*1024,'x')+"\"}");
  EXPECT_EQ(OB_SIZE_OVERFLOW,FileScanReader::infer(options));
  std::string bytes;
  for (int i=0;i<1025;++i) { bytes+="{\"k"+std::to_string(i)+"\":1}\n"; }
  options=input(bytes); EXPECT_EQ(OB_SIZE_OVERFLOW,FileScanReader::infer(options));
  bytes="{\""+std::string(9*1024*1024,'a')+"\":1}\n{\""+std::string(9*1024*1024,'b')+"\":2}\n";
  options=input(bytes); EXPECT_EQ(OB_SIZE_OVERFLOW,FileScanReader::infer(options));
}

TEST_F(JsonlReaderTest, file_change_detection_and_repeated_inference) {
  auto options=input("{\"x\":1}\n"); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options));
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options));
  std::ofstream out(options.path); out<<"{\"renamed\":\"text\"}\n"; out.close();
  std::vector<FileCell> row; EXPECT_EQ(OB_INVALID_DATA,reader.next(row)); EXPECT_EQ(OB_INVALID_DATA,reader.rescan());
  ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options)); ASSERT_EQ(1,options.columns.size()); EXPECT_EQ("renamed",options.columns[0].name);
  ASSERT_EQ(OB_SUCCESS,reader.open(options)); ASSERT_EQ(OB_SUCCESS,reader.next(row)); EXPECT_EQ("text",row[0].text);
}

TEST(JsonlParserTest, entry_points_aliases_and_literal_options) {
  for (const auto *query : {"select * from read_json('/tmp/a.jsonl')","select * from read_json('/tmp/a.jsonl',format='newline_delimited',sample_size=-1) f","select j.* from read_ndjson('/tmp/a.jsonl') as j"}) {
    ObArenaAllocator alloc; ObParser parser(alloc,0); ParseResult result;
    ASSERT_EQ(OB_SUCCESS,parser.parse(ObString::make_string(query),result))<<query; parser.free_result(result);
  }
}
