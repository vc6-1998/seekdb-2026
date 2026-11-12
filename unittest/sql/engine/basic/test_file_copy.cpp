// Copyright (c) 2025 OceanBase. Apache-2.0.
#include <gtest/gtest.h>
#include <filesystem>
#include <fstream>
#include <unistd.h>
#include "sql/engine/basic/ob_file_csv_writer.h"
#include "sql/parser/ob_parser.h"
using namespace oceanbase::common;
using namespace oceanbase::sql;
class FileCopyTest : public ::testing::Test {
protected:
  std::string dir;
  void SetUp() override { char name[]="/tmp/seekdb-copy-XXXXXX";char *p=::mkdtemp(name);ASSERT_NE(nullptr,p);dir=p; }
  void TearDown() override { if(dir.find("/tmp/seekdb-copy-")==0){std::filesystem::remove_all(dir);} }
  FileScanOptions options(){FileScanOptions o;o.path=dir+"/result.csv";o.header=true;o.null_string="NULL";return o;}
  ObString root(){return ObString(dir.size(),dir.data());}
  FileCell cell(const std::string &s){FileCell c;c.text=s;c.is_null=false;return c;}
  size_t temporaries(){size_t n=0;for(const auto &e:std::filesystem::directory_iterator(dir)){if(e.path().filename().string().find(".seekdb-copy-")==0){++n;}}return n;}
};
TEST_F(FileCopyTest, quotes_nulls_empty_unicode_and_nul_roundtrip){
  auto o=options();FileCsvWriter writer;ASSERT_EQ(OB_SUCCESS,writer.begin(o,root()));EXPECT_FALSE(std::filesystem::exists(o.path));
  ASSERT_EQ(OB_SUCCESS,writer.row({cell("a"),cell("b"),cell("c")}));ASSERT_EQ(OB_SUCCESS,writer.row({cell("中文\n\"quoted\""),cell(""),FileCell()}));ASSERT_EQ(OB_SUCCESS,writer.row({cell(std::string("a\0b",3)),cell("NULL"),cell("x,y")}));ASSERT_EQ(OB_SUCCESS,writer.finish());EXPECT_EQ(0,temporaries());
  ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(o));FileScanReader reader;ASSERT_EQ(OB_SUCCESS,reader.open(o));std::vector<FileCell> row;ASSERT_EQ(OB_SUCCESS,reader.next(row));EXPECT_EQ("中文\n\"quoted\"",row[0].text);EXPECT_FALSE(row[1].is_null);EXPECT_TRUE(row[2].is_null);ASSERT_EQ(OB_SUCCESS,reader.next(row));EXPECT_EQ(std::string("a\0b",3),row[0].text);EXPECT_FALSE(row[1].is_null);EXPECT_EQ("NULL",row[1].text);
}
TEST_F(FileCopyTest, abort_and_existing_target_preserve_data){
  auto o=options();{FileCsvWriter w;ASSERT_EQ(OB_SUCCESS,w.begin(o,root()));ASSERT_EQ(OB_SUCCESS,w.row({cell("partial")}));EXPECT_EQ(1,temporaries());}EXPECT_EQ(0,temporaries());EXPECT_FALSE(std::filesystem::exists(o.path));
  {std::ofstream out(o.path);out<<"existing";}FileCsvWriter w;EXPECT_EQ(OB_FILE_ALREADY_EXIST,w.begin(o,root()));std::ifstream in(o.path);std::string text;in>>text;EXPECT_EQ("existing",text);
}
TEST_F(FileCopyTest, publication_race_never_overwrites_target){
  auto o=options();FileCsvWriter w;ASSERT_EQ(OB_SUCCESS,w.begin(o,root()));ASSERT_EQ(OB_SUCCESS,w.row({cell("new")}));{std::ofstream out(o.path);out<<"winner";}EXPECT_EQ(OB_FILE_ALREADY_EXIST,w.finish());EXPECT_EQ(0,temporaries());std::ifstream in(o.path);std::string text;in>>text;EXPECT_EQ("winner",text);
}
TEST_F(FileCopyTest, rejects_symlink_target_escape_and_changed_parent){
  auto o=options();ASSERT_EQ(0,::symlink("/tmp/seekdb-copy-must-not-create",o.path.c_str()));FileCsvWriter w;EXPECT_EQ(OB_FILE_ALREADY_EXIST,w.begin(o,root()));std::string canonical;EXPECT_EQ(OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS,FileCsvWriter::validate_output(root(),"/etc/seekdb.csv",canonical));
  std::filesystem::create_directory(dir+"/sub");o.path=dir+"/sub/result.csv";ASSERT_EQ(OB_SUCCESS,w.begin(o,root()));ASSERT_EQ(OB_SUCCESS,w.row({cell("x")}));std::filesystem::rename(dir+"/sub",dir+"/renamed");EXPECT_NE(OB_SUCCESS,w.finish());EXPECT_TRUE(std::filesystem::is_empty(dir+"/renamed"));
}
TEST_F(FileCopyTest, input_open_rechecks_the_actual_descriptor_root){
  auto inside=dir+"/inside";std::filesystem::create_directory(inside);auto outside=dir+"-outside";std::filesystem::create_directory(outside);
  {std::ofstream out(inside+"/in.csv");out<<"id\n1\n";}
  FileScanOptions o;o.path=inside+"/in.csv";o.secure_root=dir;ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(o));
  ASSERT_EQ(0,::link((inside+"/in.csv").c_str(),(outside+"/in.csv").c_str()));
  // Refresh the fingerprint after creating the hard link (ctime changes).
  ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(o));std::filesystem::rename(inside,dir+"/old");ASSERT_EQ(0,::symlink(outside.c_str(),inside.c_str()));
  FileScanReader reader;EXPECT_EQ(OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS,reader.open(o));std::filesystem::remove_all(outside);
}
TEST(FileCopyParserTest, copy_table_query_and_options){
  for(const auto *sql:{"copy t to '/tmp/a.csv'","copy db.t to '/tmp/a.csv' (format csv,header)","copy (select * from read_csv('/tmp/in.csv') order by id) to '/tmp/out.csv' (format csv,header,nullstr 'NULL')","copy (select 1 as x) to '/tmp/a.csv' (header false,delimiter '|',quote 'x',escape 'y')","copy (select 1 union all select 2) to '/tmp/a.csv'"}){ObArenaAllocator a;ObParser p(a,0);ParseResult r;ASSERT_EQ(OB_SUCCESS,p.parse(ObString::make_string(sql),r))<<sql;EXPECT_EQ(T_SELECT,r.result_tree_->children_[0]->type_);p.free_result(r);}
}
