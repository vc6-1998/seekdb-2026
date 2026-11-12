/*
 * Copyright (c) 2025 OceanBase.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <cstdio>
#include <memory>
#include <string>
#include <vector>
#include <unordered_map>
#include <sys/stat.h>
#include "lib/ob_errno.h"
#include "lib/string/ob_string.h"
#include "lib/allocator/ob_allocator.h"

namespace oceanbase
{
namespace sql
{

class ParquetReader;

enum class FileColumnType : int32_t {
  NULL_VALUE, BIGINT, DOUBLE, BOOLEAN, VARCHAR, DATE, DATETIME
};

struct FileCell {
  FileCell() : text(), is_null(true) {}
  std::string text;
  bool is_null;
};

struct FileColumn {
  FileColumn() : name(), type(FileColumnType::NULL_VALUE), nullable(false), fractional_scale(0), max_length(0) {}
  std::string name;
  FileColumnType type;
  bool nullable;
  uint8_t fractional_scale;
  int32_t max_length;
};

struct FileScanOptions {
  FileScanOptions() : path(), format("csv"), header(true), delimiter(','), quote('"'),
                      escape('"'), null_string(), columns(), fingerprint() {}
  std::string path;
  std::string secure_root;
  std::string format;
  bool header;
  char delimiter;
  char quote;
  char escape;
  std::string null_string;
  std::vector<FileColumn> columns;
  std::string fingerprint;
};

// Only schema and one bounded record/page are retained. Inference and execution
// use separate passes; execution verifies the file identity before every read.
class FileScanReader {
public:
  FileScanReader();
  ~FileScanReader();
  int open(const FileScanOptions &options, const std::vector<int64_t> *projection = nullptr);
  int next(std::vector<FileCell> &cells);
  int next_batch(std::vector<std::vector<FileCell>> &rows, size_t max_rows = 128);
  static bool is_encoded(const common::ObString &bytes);
  int rescan();
  void close();
  static int infer(FileScanOptions &options);
  static int validate_path(const common::ObString &root, const std::string &path,
                           std::string &canonical, bool pattern = false);
  static int discover(const std::string &root, const std::string &pattern,
                      std::vector<std::string> &files);
  static const char *type_name(FileColumnType type);
  // Strict ASCII tokens, independent of the process locale. NULL is supplied
  // by the format reader; empty quoted strings remain VARCHAR.
  static FileColumnType classify(const std::string &text);
  static bool parse_boolean(const std::string &text, bool &value);
  static bool parse_int64(const std::string &text, int64_t &value);
  static bool parse_double(const std::string &text, double &value);
  static FileColumnType widen(FileColumnType left, FileColumnType right);
  static std::string fingerprint(const struct stat &status);
  static int encode(const FileScanOptions &options, common::ObIAllocator &allocator,
                    common::ObString &encoded);
  static int decode(const common::ObString &encoded, FileScanOptions &options);
private:
  int check_unchanged();
  int read_csv(std::vector<FileCell> &cells);
  int read_json(std::vector<FileCell> &cells, bool inference);
  int read_json_record(std::string &record);
  int fail(int code, const char *message);
  std::unique_ptr<ParquetReader> parquet_;
  std::vector<int64_t> projection_;
  bool project_all_ = true;
  FILE *file_;
  FileScanOptions options_;
  std::vector<std::string> names_;
  int64_t line_;
  int64_t record_line_ = 1;
  size_t column_ = 1;
  int64_t rows_;
  size_t schema_bytes_ = 0;
  std::unordered_map<std::string, size_t> json_column_indices_;
  FileScanReader(const FileScanReader &) = delete;
  FileScanReader &operator=(const FileScanReader &) = delete;
};

} // namespace sql
} // namespace oceanbase
