// Copyright (c) 2025 OceanBase. Apache-2.0.
#include <gtest/gtest.h>
#include <fstream>
#include <filesystem>
#include <unistd.h>
#include <sys/stat.h>
#include "sql/engine/basic/ob_file_scan_utils.h"
#include "sql/parser/ob_parser.h"
using namespace oceanbase::common;
using namespace oceanbase::sql;

class FileDiscoveryTest : public ::testing::Test {
protected:
  std::string dir;
  void SetUp() override { char pattern[]="/tmp/seekdb-discovery-XXXXXX"; char *p=::mkdtemp(pattern); ASSERT_NE(nullptr,p); dir=p; }
  void TearDown() override { if (dir.compare(0,22,"/tmp/seekdb-discovery-")==0) { std::filesystem::remove_all(dir); } }
  void file(const std::string &name) { std::ofstream out(dir+"/"+name); out<<"test"; }
  int discover(const std::string &pattern,std::vector<std::string> &files) { return FileScanReader::discover(dir,dir+"/"+pattern,files); }
  FileScanOptions options(const std::string &pattern="*") { FileScanOptions o; o.path=dir+"/"+pattern; o.secure_root=dir; o.format="glob"; return o; }
};
TEST_F(FileDiscoveryTest, sorted_regular_files_only_and_no_match) {
  file("b.csv");file("a.csv");file("c.jsonl");file(".hidden.csv");ASSERT_EQ(0,::mkdir((dir+"/folder.csv").c_str(),0700));ASSERT_EQ(0,::mkfifo((dir+"/pipe.csv").c_str(),0600));
  std::vector<std::string> files;
  ASSERT_EQ(OB_SUCCESS,discover("*.csv",files)); EXPECT_EQ((std::vector<std::string>{dir+"/a.csv",dir+"/b.csv"}),files);
  ASSERT_EQ(OB_SUCCESS,discover(".*.csv",files));EXPECT_EQ((std::vector<std::string>{dir+"/.hidden.csv"}),files);
  ASSERT_EQ(OB_SUCCESS,discover("nothing*",files));EXPECT_TRUE(files.empty());
  ASSERT_EQ(OB_SUCCESS,discover("missing/deep/*.csv",files));EXPECT_TRUE(files.empty());
  ASSERT_EQ(OB_SUCCESS,discover("a.csv/not-a-dir/*.csv",files));EXPECT_TRUE(files.empty());
  ASSERT_EQ(OB_SUCCESS,discover("a.csv",files));EXPECT_EQ((std::vector<std::string>{dir+"/a.csv"}),files);
}
TEST_F(FileDiscoveryTest, directory_wildcards_brackets_question_and_recursive_star) {
  ASSERT_EQ(0,::mkdir((dir+"/d1").c_str(),0700));ASSERT_EQ(0,::mkdir((dir+"/d2").c_str(),0700));ASSERT_EQ(0,::mkdir((dir+"/d1/deep").c_str(),0700));
  file("root.csv");file("d1/a.csv");file("d2/b.csv");file("d1/deep/c.csv");file("d1/other.jsonl");
  std::vector<std::string> files;
  ASSERT_EQ(OB_SUCCESS,discover("d?/[ab].csv",files));EXPECT_EQ((std::vector<std::string>{dir+"/d1/a.csv",dir+"/d2/b.csv"}),files);
  ASSERT_EQ(OB_SUCCESS,discover("**/*.csv",files));EXPECT_EQ((std::vector<std::string>{dir+"/d1/a.csv",dir+"/d1/deep/c.csv",dir+"/d2/b.csv",dir+"/root.csv"}),files);
  ASSERT_EQ(OB_SUCCESS,discover("**/**/a.csv",files));EXPECT_EQ((std::vector<std::string>{dir+"/d1/a.csv"}),files);
}
TEST_F(FileDiscoveryTest, unicode_and_literal_special_characters) {
  file("中文 name.csv");file("literal[.csv");std::vector<std::string> files;
  ASSERT_EQ(OB_SUCCESS,discover("中文*.csv",files));EXPECT_EQ((std::vector<std::string>{dir+"/中文 name.csv"}),files);
  ASSERT_EQ(OB_SUCCESS,discover("literal[[]*.csv",files));EXPECT_EQ((std::vector<std::string>{dir+"/literal[.csv"}),files);
}
TEST_F(FileDiscoveryTest, safe_symlinks_are_canonicalized_and_directory_loops_are_skipped) {
  file("a.csv");ASSERT_EQ(0,::symlink((dir+"/a.csv").c_str(),(dir+"/alias.csv").c_str()));ASSERT_EQ(0,::symlink(dir.c_str(),(dir+"/loop").c_str()));
  ASSERT_EQ(0,::symlink((dir+"/missing").c_str(),(dir+"/dangling.csv").c_str()));std::vector<std::string> files;
  ASSERT_EQ(OB_SUCCESS,discover("**",files));EXPECT_EQ((std::vector<std::string>{dir+"/a.csv"}),files);
}
TEST_F(FileDiscoveryTest, rejects_path_escape_and_file_symlink_escape) {
  std::vector<std::string> files;std::string checked;
  EXPECT_EQ(OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS,FileScanReader::discover(dir,"/etc/*",files));
  EXPECT_EQ(OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS,discover("*/../../etc/*",files));
  EXPECT_EQ(OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS,FileScanReader::validate_path(ObString::make_string(dir.c_str()),"file:///etc/*",checked,true));
  ASSERT_EQ(0,::symlink("/etc/passwd",(dir+"/escape.csv").c_str()));EXPECT_EQ(OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS,discover("*.csv",files));
}
TEST_F(FileDiscoveryTest, inference_does_not_enumerate_and_rescan_keeps_snapshot) {
  file("a.csv");auto o=options();ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(o));ASSERT_EQ(1,o.columns.size());EXPECT_EQ("file",o.columns[0].name);EXPECT_FALSE(o.columns[0].nullable);
  FileScanReader reader;ASSERT_EQ(OB_SUCCESS,reader.open(o));file("later.csv");std::vector<FileCell> row;
  for (int pass=0;pass<2;++pass) { ASSERT_EQ(OB_SUCCESS,reader.next(row));EXPECT_EQ(dir+"/a.csv",row[0].text);EXPECT_EQ(OB_ITER_END,reader.next(row));ASSERT_EQ(OB_SUCCESS,reader.rescan()); }
  ASSERT_EQ(OB_SUCCESS,reader.open(o));std::vector<std::vector<FileCell>> rows;ASSERT_EQ(OB_SUCCESS,reader.next_batch(rows));EXPECT_EQ(2,rows.size());
}
TEST_F(FileDiscoveryTest, descriptor_carries_root_and_rejects_truncations) {
  auto o=options("*.csv");ASSERT_EQ(OB_SUCCESS,FileScanReader::infer(o));ObArenaAllocator allocator;ObString encoded;FileScanOptions decoded;
  ASSERT_EQ(OB_SUCCESS,FileScanReader::encode(o,allocator,encoded));ASSERT_EQ(OB_SUCCESS,FileScanReader::decode(encoded,decoded));EXPECT_EQ(dir,decoded.secure_root);EXPECT_EQ("glob",decoded.format);
  for (int i=0;i<encoded.length();++i) { EXPECT_NE(OB_SUCCESS,FileScanReader::decode(ObString(i,encoded.ptr()),decoded)); }
}
TEST_F(FileDiscoveryTest, match_and_recursion_limits_are_bounded) {
  for (int i=0;i<16385;++i) { file("f"+std::to_string(i)); }
  std::vector<std::string> files;EXPECT_EQ(OB_SIZE_OVERFLOW,discover("f*",files));EXPECT_TRUE(files.empty());
  std::string sub=dir;
  for (int i=0;i<66;++i) { sub+="/d";ASSERT_EQ(0,::mkdir(sub.c_str(),0700)); }
  EXPECT_EQ(OB_SIZE_OVERFLOW,discover("**/x",files));
}
TEST(FileInterfaceParserTest, describe_marker_keeps_explain_and_table_describe_separate) {
  for (const auto *query:{"describe select * from read_csv('/tmp/a.csv')","desc select * from read_json('/tmp/a.jsonl')","DESCRIBE SELECT * FROM read_parquet('/tmp/a.parquet')"}) {
    ObArenaAllocator a;ObParser parser(a,0);ParseResult result;ASSERT_EQ(OB_SUCCESS,parser.parse(ObString::make_string(query),result))<<query;
    ASSERT_NE(nullptr,result.result_tree_);const auto *stmt=result.result_tree_->children_[0];EXPECT_EQ(T_EXPLAIN,stmt->type_);ASSERT_NE(nullptr,stmt->children_[0]);EXPECT_EQ(T_SHOW_COLUMNS,stmt->children_[0]->type_);EXPECT_EQ(0,stmt->value_);parser.free_result(result);
  }
  for (const auto *query:{"explain select 1","desc extended select 1","explain basic select 1","desc update t set x=1"}) {
    ObArenaAllocator a;ObParser parser(a,0);ParseResult result;ASSERT_EQ(OB_SUCCESS,parser.parse(ObString::make_string(query),result));EXPECT_EQ(0,result.result_tree_->children_[0]->value_);parser.free_result(result);
  }
  ObArenaAllocator a;ObParser parser(a,0);ParseResult result;ASSERT_EQ(OB_SUCCESS,parser.parse(ObString("describe t"),result));EXPECT_EQ(T_SHOW_COLUMNS,result.result_tree_->children_[0]->type_);parser.free_result(result);
}
TEST(FileInterfaceParserTest, file_entry_points_named_options_and_glob_aliases) {
  for (const auto *query:{"select file from glob('/tmp/*.csv')","select g.file from glob('/tmp/**/*.csv') as g","describe select * from glob('/tmp/*')","select f.* from read_csv('/tmp/a',header=true,sample_size=-1) f","select * from read_json('/tmp/a',format='newline_delimited') as j","select * from read_parquet('/tmp/a',format='parquet') p"}) {
    ObArenaAllocator a;ObParser parser(a,0);ParseResult result;ASSERT_EQ(OB_SUCCESS,parser.parse(ObString::make_string(query),result))<<query;parser.free_result(result);
  }
}
