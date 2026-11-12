// Copyright (c) 2025 OceanBase. Apache-2.0.
#include <gtest/gtest.h>
#include <fstream>
#include <iterator>
#include <unistd.h>
#include "sql/engine/basic/ob_file_scan_utils.h"
#include "sql/parser/ob_parser.h"
using namespace oceanbase::common;
using namespace oceanbase::sql;

class ParquetReaderTest : public ::testing::Test {
protected:
  std::string dir;
  void SetUp() override {
    char pattern[]="/tmp/seekdb-parquet-unit-XXXXXX";
    char *created=::mkdtemp(pattern); ASSERT_NE(nullptr,created); dir=created;
  }
  void TearDown() override { ::unlink((dir+"/input.parquet").c_str()); ::rmdir(dir.c_str()); }
  std::string fixture(const std::string &name) {
    const char *source=std::getenv("SEEKDB_TEST_SOURCE_ROOT");
    std::ifstream in(std::string(source ? source : ".")+"/unittest/sql/engine/basic/data/parquet/"+name,std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(in),{});
  }
  FileScanOptions input(const std::string &bytes) {
    std::ofstream out(dir+"/input.parquet",std::ios::binary); out.write(bytes.data(),bytes.size()); out.close();
    FileScanOptions options; options.path=dir+"/input.parquet"; options.format="parquet"; return options;
  }
};
TEST_F(ParquetReaderTest, plain_dictionary_snappy_and_v1_v2_match_independent_writer) {
  for (const auto *version:{"v1","v2"}) for (const auto *encoding:{"plain","dict"}) for (const auto *codec:{"none","snappy"}) {
    const std::string name=std::string(version)+"-"+encoding+"-"+codec+".parquet";
    auto bytes=fixture(name); ASSERT_FALSE(bytes.empty())<<name;
    auto options=input(bytes); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options))<<name;
    ASSERT_EQ(5,options.columns.size()); EXPECT_EQ(FileColumnType::BIGINT,options.columns[0].type);
    EXPECT_FALSE(options.columns[0].nullable); EXPECT_TRUE(options.columns[1].nullable);
    EXPECT_EQ(FileColumnType::BOOLEAN,options.columns[2].type); EXPECT_EQ(FileColumnType::DOUBLE,options.columns[3].type);
    FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options)); std::vector<FileCell> row;
    for (int i=0;i<17;++i) {
      ASSERT_EQ(OB_SUCCESS,reader.next(row))<<name<<" row "<<i; ASSERT_EQ(5,row.size());
      EXPECT_EQ(std::to_string(i),row[0].text);
      EXPECT_EQ(i%3==0,row[1].is_null); if (i%3) { EXPECT_EQ(std::to_string(-i*10000000000LL),row[1].text); }
      EXPECT_EQ(i%5==0,row[2].is_null); if (i%5) { EXPECT_EQ(i%2==0 ? "true":"false",row[2].text); }
      EXPECT_EQ(i%4==0,row[3].is_null); if (i%4) { EXPECT_EQ(std::to_string(i)+".25",row[3].text); }
      EXPECT_EQ(i%6==0,row[4].is_null); if (i%6) { EXPECT_EQ(i%3==0 ? "hello":i%3==1 ? "中文":"",row[4].text); }
    }
    EXPECT_EQ(OB_ITER_END,reader.next(row))<<name;
  }
}
TEST_F(ParquetReaderTest, empty_file_uses_footer_schema) {
  auto options=input(fixture("empty.parquet")); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options)); ASSERT_EQ(5,options.columns.size());
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options)); std::vector<FileCell> row; EXPECT_EQ(OB_ITER_END,reader.next(row));
}
TEST_F(ParquetReaderTest, projection_order_and_rescan_keep_original_column_slots) {
  auto options=input(fixture("v2-dict-snappy.parquet")); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options));
  std::vector<int64_t> projection{4,0}; FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options,&projection));
  for (int pass=0;pass<3;++pass) {
    std::vector<std::vector<FileCell>> rows; int count=0,ret;
    while ((ret=reader.next_batch(rows,3))==OB_SUCCESS) {
      for (const auto &row:rows) { ASSERT_EQ(5,row.size()); EXPECT_EQ(std::to_string(count),row[0].text); EXPECT_TRUE(row[1].is_null); ++count; }
    }
    EXPECT_EQ(OB_ITER_END,ret); EXPECT_EQ(17,count); ASSERT_EQ(OB_SUCCESS,reader.rescan());
  }
}
TEST_F(ParquetReaderTest, empty_projection_counts_rows_without_loading_pages) {
  auto options=input(fixture("v1-plain-none.parquet")); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options));
  std::vector<int64_t> projection; FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options,&projection));
  std::vector<FileCell> row; for (int i=0;i<17;++i) { ASSERT_EQ(OB_SUCCESS,reader.next(row)); for (const auto &v:row) { EXPECT_TRUE(v.is_null); } }
  EXPECT_EQ(OB_ITER_END,reader.next(row));
}
TEST_F(ParquetReaderTest, rejects_invalid_projection_and_descriptor_roundtrip) {
  auto options=input(fixture("v1-plain-none.parquet")); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options));
  ObArenaAllocator allocator; ObString bytes; FileScanOptions decoded;
  ASSERT_EQ(OB_SUCCESS,FileScanReader::encode(options,allocator,bytes)); ASSERT_EQ(OB_SUCCESS,FileScanReader::decode(bytes,decoded)); EXPECT_EQ("parquet",decoded.format);
  FileScanReader reader; for (const auto &projection:std::vector<std::vector<int64_t>>{{-1},{5},{0,0}}) { EXPECT_EQ(OB_INVALID_ARGUMENT,reader.open(decoded,&projection)); }
}
TEST_F(ParquetReaderTest, rejects_corrupt_magic_length_and_truncation) {
  auto bytes=fixture("v1-plain-none.parquet"); ASSERT_GT(bytes.size(),100);
  for (size_t i=0;i<bytes.size();i+=37) { auto options=input(bytes.substr(0,i)); EXPECT_NE(OB_SUCCESS,FileScanReader::infer(options))<<i; }
  for (size_t offset:{size_t(0),bytes.size()-1}) { auto corrupt=bytes; corrupt[offset]^=1; auto options=input(corrupt); EXPECT_NE(OB_SUCCESS,FileScanReader::infer(options)); }
  auto corrupt=bytes; for (int i=0;i<4;++i) { corrupt[corrupt.size()-8+i]=char(0xff); }
  auto options=input(corrupt); EXPECT_EQ(OB_SIZE_OVERFLOW,FileScanReader::infer(options));
}
TEST_F(ParquetReaderTest, checksum_protects_selected_pages) {
  auto bytes=fixture("v1-plain-none.parquet"); ASSERT_GT(bytes.size(),100); bytes[40]^=1;
  auto options=input(bytes); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options));
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options)); std::vector<FileCell> row;
  EXPECT_NE(OB_SUCCESS,reader.next(row));
}
TEST_F(ParquetReaderTest, detects_file_changes_at_open_next_and_rescan) {
  auto bytes=fixture("v2-dict-snappy.parquet"); auto options=input(bytes); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options));
  FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options));
  std::ofstream out(options.path,std::ios::app); out<<"x"; out.close(); std::vector<FileCell> row;
  EXPECT_EQ(OB_INVALID_DATA,reader.next(row)); EXPECT_EQ(OB_INVALID_DATA,reader.rescan()); EXPECT_EQ(OB_INVALID_DATA,reader.open(options));
}

namespace {
// Minimal independent Compact Thrift writer for malformed page/decoder tests.
// Production metadata parsing is not reused to construct its own fixtures.
std::string pq_var(uint64_t v) {
  std::string s; do { unsigned b=v&127; v>>=7; s.push_back(b|(v ? 128:0)); } while (v); return s;
}
std::string pq_int(int64_t v) { return pq_var((static_cast<uint64_t>(v)<<1)^static_cast<uint64_t>(v>>63)); }
std::string pq_field(int id,int type,const std::string &value) { return std::string(1,type)+pq_int(id)+value; }
std::string pq_i(int id,int64_t v) { return pq_field(id,5,pq_int(v)); }
std::string pq_string(int id,const std::string &v) { return pq_field(id,8,pq_var(v.size())+v); }
std::string pq_struct(int id,const std::string &v) { return pq_field(id,12,v+char(0)); }
std::string pq_list(int id,int type,const std::vector<std::string> &values) {
  std::string body(1,(values.size()<<4)|type); for (const auto &v:values) { body+=v; } return pq_field(id,9,body);
}
std::string pq_le(uint64_t v,size_t n) { std::string s; for (size_t i=0;i<n;++i) { s.push_back(v>>(i*8)); } return s; }
std::string pq_page(int kind,const std::string &body,int count,int encoding,int uncompressed=-1) {
  std::string specific=pq_i(1,count)+pq_i(2,encoding);
  if (kind==0) { specific+=pq_i(3,3)+pq_i(4,3); }
  return pq_i(1,kind)+pq_i(2,uncompressed<0 ? body.size():uncompressed)+pq_i(3,body.size())
      +pq_struct(kind==0 ? 5:7,specific)+char(0)+body;
}
std::string pq_file(const std::string &pages,bool optional,int rows,int codec=0,int64_t dictionary=-1,int64_t data=4) {
  const auto root=pq_string(4,"schema")+pq_i(5,1)+char(0);
  const auto leaf=pq_i(1,2)+pq_i(3,optional ? 1:0)+pq_string(4,"x")+char(0);
  auto meta=pq_i(1,2)+pq_list(2,5,{pq_int(0),pq_int(3),pq_int(8)})+pq_list(3,8,{pq_var(1)+"x"})
      +pq_i(4,codec)+pq_field(5,6,pq_int(rows))+pq_field(6,6,pq_int(pages.size()))
      +pq_field(7,6,pq_int(pages.size()))+pq_field(9,6,pq_int(data));
  if (dictionary>=0) { meta+=pq_field(11,6,pq_int(dictionary)); }
  const auto chunk=pq_field(2,6,pq_int(0))+pq_struct(3,meta)+char(0);
  const auto group=pq_list(1,12,{chunk})+pq_field(2,6,pq_int(pages.size()))+pq_field(3,6,pq_int(rows))+char(0);
  const auto footer=pq_i(1,1)+pq_list(2,12,{root,leaf})+pq_field(3,6,pq_int(rows))+pq_list(4,12,{group})+char(0);
  return "PAR1"+pages+footer+pq_le(footer.size(),4)+"PAR1";
}
}
TEST_F(ParquetReaderTest, snappy_literal_and_all_copy_tags_have_strict_bounds) {
  const std::string plain(8,'x');
  // 8-byte literal, overlapping copy-1, copy-2 and copy-4 forms.
  for (const auto &encoded:std::vector<std::string>{std::string(1,8)+char(28)+plain,
       std::string(1,8)+char(0)+"x"+char(13)+char(1),
       std::string(1,8)+char(0)+"x"+char(26)+pq_le(1,2),
       std::string(1,8)+char(0)+"x"+char(27)+pq_le(1,4)}) {
    auto options=input(pq_file(pq_page(0,encoded,1,0,8),false,1,1)); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options));
    FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options)); std::vector<FileCell> row;
    ASSERT_EQ(OB_SUCCESS,reader.next(row)); EXPECT_EQ(std::to_string(static_cast<int64_t>(0x7878787878787878LL)),row[0].text);
  }
  for (const auto &bad:std::vector<std::string>{"",std::string(1,7),std::string(1,8)+char(1)+char(0),
       std::string(1,8)+char(1)+char(1),std::string(1,8)+char(28)+"short",
       std::string(1,8)+char(28)+plain+char(0),std::string(12,char(255))}) {
    auto options=input(pq_file(pq_page(0,bad,1,0,8),false,1,1)); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options));
    FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options)); std::vector<FileCell> row; EXPECT_NE(OB_SUCCESS,reader.next(row));
  }
}
TEST_F(ParquetReaderTest, hybrid_levels_allow_only_final_packed_padding) {
  for (const auto &levels:std::vector<std::string>{std::string(1,6)+char(1),std::string(1,3)+char(7)}) {
    const auto body=pq_le(levels.size(),4)+levels+pq_le(1,8)+pq_le(2,8)+pq_le(3,8);
    auto options=input(pq_file(pq_page(0,body,3,0),true,3)); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options));
    FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options)); std::vector<FileCell> row;
    for (int i=1;i<=3;++i) { ASSERT_EQ(OB_SUCCESS,reader.next(row)); EXPECT_EQ(std::to_string(i),row[0].text); }
    EXPECT_EQ(OB_ITER_END,reader.next(row));
  }
  for (const auto &levels:std::vector<std::string>{std::string(1,8)+char(1),std::string(1,0),std::string(1,6)+char(2),std::string(1,char(255))}) {
    const auto body=pq_le(levels.size(),4)+levels+pq_le(1,8)+pq_le(2,8)+pq_le(3,8);
    auto options=input(pq_file(pq_page(0,body,3,0),true,3)); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options));
    FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options)); std::vector<std::vector<FileCell>> rows;
    EXPECT_NE(OB_SUCCESS,reader.next_batch(rows));
  }
}
TEST_F(ParquetReaderTest, dictionary_zero_width_and_invalid_indices) {
  const auto dictionary=pq_page(2,pq_le(42,8),1,0);
  for (bool valid:{true,false}) {
    const auto ids=std::string(1,valid ? 0:1)+char(6)+(valid ? "":std::string(1,1));
    auto options=input(pq_file(dictionary+pq_page(0,ids,3,8),false,3,0,4,4+dictionary.size())); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options));
    FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options)); std::vector<FileCell> row;
    if (valid) { for (int i=0;i<3;++i) { ASSERT_EQ(OB_SUCCESS,reader.next(row)); EXPECT_EQ("42",row[0].text); } }
    else { EXPECT_EQ(OB_INVALID_DATA,reader.next(row)); }
  }
}
TEST_F(ParquetReaderTest, adversarial_page_lengths_offsets_and_plain_payloads) {
  for (const auto &page:std::vector<std::string>{pq_page(0,pq_le(1,7),1,0),pq_page(0,pq_le(1,8)+"tail",1,0),
       pq_page(0,pq_le(1,8),2,0),pq_page(0,pq_le(1,8),0,0),
       pq_page(0,pq_le(1,8),1,0)+pq_page(0,pq_le(2,8),1,0),
       pq_i(1,0)+pq_i(2,INT32_MAX)+pq_i(3,INT32_MAX)+char(0)}) {
    auto options=input(pq_file(page,false,1)); ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(options));
    FileScanReader reader; ASSERT_EQ(OB_SUCCESS,reader.open(options)); std::vector<FileCell> row; EXPECT_NE(OB_SUCCESS,reader.next(row));
  }
  auto options=input(pq_file(pq_page(0,pq_le(1,8),1,0),false,1,0,-1,INT64_MAX)); EXPECT_EQ(OB_INVALID_DATA,FileScanReader::infer(options));
}
