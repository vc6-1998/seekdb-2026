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

#define USING_LOG_PREFIX SQL_ENG
#include "sql/engine/basic/ob_file_scan_utils.h"
#include "sql/engine/basic/ob_parquet_reader.h"
#include <algorithm>
#include <cerrno>
#include <charconv>
#include <fast_float/fast_float.h>
#include <climits>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <dirent.h>
#include <atomic>
#include "sql/engine/basic/ob_file_csv_writer.h"
#include <fnmatch.h>
#include <set>
#include <unordered_set>
#include <rapidjson/reader.h>
#include <rapidjson/memorystream.h>
#include <rapidjson/error/en.h>
#include "lib/charset/ob_charset.h"
#include <unistd.h>
#include "lib/string/ob_sql_string.h"
#include "lib/worker.h"

namespace oceanbase
{
namespace sql
{
using namespace common;
namespace {
constexpr size_t file_max_record = 16 * 1024 * 1024;
constexpr size_t file_max_columns = 1024;
constexpr size_t file_max_batch_bytes = 4 * 1024 * 1024;

std::string file_lower(std::string text)
{
  for (char &c : text) { if (c >= 'A' && c <= 'Z') { c += 'a' - 'A'; } }
  return text;
}

bool file_utf8(const std::string &text)
{
  for (size_t i = 0; i < text.size();) {
    const unsigned char c = text[i++];
    if (c < 0x80) { continue; }
    int count = c >= 0xc2 && c <= 0xdf ? 1 : c >= 0xe0 && c <= 0xef ? 2
        : c >= 0xf0 && c <= 0xf4 ? 3 : -1;
    if (count < 0 || i + count > text.size()) { return false; }
    const unsigned char first = text[i];
    if ((c == 0xe0 && first < 0xa0) || (c == 0xed && first >= 0xa0)
        || (c == 0xf0 && first < 0x90) || (c == 0xf4 && first >= 0x90)) { return false; }
    while (count--) { if ((static_cast<unsigned char>(text[i++]) & 0xc0) != 0x80) { return false; } }
  }
  return true;
}

// Only decimal SQL-style numbers are candidates. Reject whitespace, hexadecimal,
// non-finite tokens, partial exponents and embedded NUL without copying input.
bool file_number(const std::string &text, bool &integral)
{
  size_t pos = 0;
  if (!text.empty() && (text[0] == '+' || text[0] == '-')) { ++pos; }
  const auto digit = [](char c) { return c >= '0' && c <= '9'; };
  size_t digits = 0;
  while (pos < text.size() && digit(text[pos])) { ++pos; ++digits; }
  integral = true;
  if (pos < text.size() && text[pos] == '.') {
    integral = false; ++pos;
    while (pos < text.size() && digit(text[pos])) { ++pos; ++digits; }
  }
  if (digits == 0) { return false; }
  if (pos < text.size() && (text[pos] == 'e' || text[pos] == 'E')) {
    integral = false; ++pos;
    if (pos < text.size() && (text[pos] == '+' || text[pos] == '-')) { ++pos; }
    const size_t exponent_start = pos;
    while (pos < text.size() && digit(text[pos])) { ++pos; }
    if (pos == exponent_start) { return false; }
  }
  return pos == text.size();
}

bool file_date(const std::string &text, bool datetime)
{
  if ((!datetime && text.size() != 10)
      || (datetime && text.size() != 19 && (text.size() < 21 || text.size() > 26))
      || text[4] != '-' || text[7] != '-') { return false; }
  if (datetime && ((text[10] != ' ' && text[10] != 'T') || text[13] != ':' || text[16] != ':'
                  || (text.size() > 19 && text[19] != '.'))) { return false; }
  for (size_t i = 0; i < text.size(); ++i) {
    if (i == 4 || i == 7 || (datetime && (i == 10 || i == 13 || i == 16 || i == 19))) { continue; }
    if (text[i] < '0' || text[i] > '9') { return false; }
  }
  const auto pair = [&](size_t offset) { return (text[offset] - '0') * 10 + text[offset + 1] - '0'; };
  const int year = pair(0) * 100 + pair(2);
  const int month = pair(5), day = pair(8);
  const int days[] = {0,31,28,31,30,31,30,31,31,30,31,30,31};
  if (year < 1 || month < 1 || month > 12 || day < 1
      || day > days[month] + (month == 2 && year % 4 == 0 && (year % 100 != 0 || year % 400 == 0))) { return false; }
  return !datetime || (pair(11) < 24 && pair(14) < 60 && pair(17) < 60);
}

// Flat JSON needs no recursive DOM. Use the same RapidJSON dependency as the
// native JSON implementation to decode strings, but retain numeric lexemes so
// integers outside int64 and large exponents never pass through a double first.
struct JsonFileField {
  std::string name;
  FileCell cell;
  FileColumnType type = FileColumnType::NULL_VALUE;
};

class JsonStringHandler : public rapidjson::BaseReaderHandler<rapidjson::UTF8<>, JsonStringHandler> {
public:
  explicit JsonStringHandler(std::string &value) : value_(value) {}
  bool String(const char *text, rapidjson::SizeType length, bool) {
    value_.assign(text, length);
    return true;
  }
private:
  std::string &value_;
};

class FlatJsonFileParser {
public:
  explicit FlatJsonFileParser(const std::string &text) : text_(text) {}
  size_t column() const { return pos_ + 1; }
  const char *error() const { return error_; }
  int parse(std::vector<JsonFileField> &fields) {
    fields.clear(); skip_space();
    if (!take('{')) { return reject("JSONL record must be a flat object"); }
    skip_space();
    if (take('}')) { return finish(); }
    std::unordered_set<std::string> keys;
    for (;;) {
      if (fields.size() >= file_max_columns) { return reject("too many JSONL fields", OB_SIZE_OVERFLOW); }
      JsonFileField field;
      if (!string(field.name)) { return OB_INVALID_ARGUMENT; }
      if (field.name.empty() || field.name.find('\0') != std::string::npos) {
        return reject("JSONL field name must be nonempty and contain no NUL");
      }
      if (!keys.insert(field.name).second) { return reject("duplicate JSONL field name"); }
      skip_space();
      if (!take(':')) { return reject("expected colon after JSONL field name"); }
      skip_space();
      if (pos_ == text_.size()) { return reject("JSONL field value is missing"); }
      if (text_[pos_] == '{' || text_[pos_] == '[') {
        return reject("nested JSONL objects and arrays are not supported", OB_NOT_SUPPORTED);
      }
      if (text_[pos_] == '"') {
        if (!string(field.cell.text)) { return OB_INVALID_ARGUMENT; }
        field.cell.is_null = false;
        field.type = FileScanReader::classify(field.cell.text);
        if (field.type != FileColumnType::DATE && field.type != FileColumnType::DATETIME) {
          field.type = FileColumnType::VARCHAR;
        }
      } else {
        const size_t start = pos_;
        while (pos_ < text_.size() && text_[pos_] != ',' && text_[pos_] != '}'
               && text_[pos_] != ' ' && text_[pos_] != '\t' && text_[pos_] != '\r') { ++pos_; }
        const std::string token(text_.data() + start, pos_ - start);
        if (token == "null") {
          field.cell.is_null = true;
        } else if (token == "true" || token == "false") {
          field.cell.is_null = false; field.cell.text = token; field.type = FileColumnType::BOOLEAN;
        } else {
          if (!number(token)) { return reject("invalid JSONL scalar value"); }
          field.cell.is_null = false; field.cell.text = token;
          field.type = FileScanReader::classify(token);
        }
      }
      fields.push_back(std::move(field));
      skip_space();
      if (take('}')) { return finish(); }
      if (!take(',')) { return reject("expected comma or closing brace in JSONL object"); }
      skip_space();
    }
  }
private:
  bool take(char value) {
    if (pos_ < text_.size() && text_[pos_] == value) { ++pos_; return true; }
    return false;
  }
  void skip_space() {
    while (pos_ < text_.size() && (text_[pos_] == ' ' || text_[pos_] == '\t' || text_[pos_] == '\r')) { ++pos_; }
  }
  int reject(const char *message, int code = OB_INVALID_ARGUMENT) { error_ = message; return code; }
  int finish() {
    skip_space();
    return pos_ == text_.size() ? OB_SUCCESS : reject("trailing content after JSONL object");
  }
  bool string(std::string &value) {
    if (pos_ == text_.size() || text_[pos_] != '"') { reject("expected JSONL string"); return false; }
    const size_t start = pos_++;
    bool escaped = false;
    while (pos_ < text_.size()) {
      const char c = text_[pos_++];
      if (!escaped && c == '"') {
        rapidjson::MemoryStream input(text_.data() + start, pos_ - start);
        JsonStringHandler handler(value);
        if (!reader_.Parse<rapidjson::kParseValidateEncodingFlag>(input, handler)) {
          pos_ = start + reader_.GetErrorOffset();
          reject("invalid JSONL string or escape"); return false;
        }
        if (!file_utf8(value)) { reject("invalid Unicode escape in JSONL string"); return false; }
        return true;
      }
      if (!escaped && c == '\\') { escaped = true; }
      else { escaped = false; }
    }
    reject("unterminated JSONL string"); return false;
  }
  static bool number(const std::string &text) {
    // JSON is stricter than CSV: no leading plus, leading zeros, '.5' or '1.'.
    size_t i = 0;
    if (i < text.size() && text[i] == '-') { ++i; }
    if (i == text.size()) { return false; }
    if (text[i] == '0') { ++i; }
    else {
      if (text[i] < '1' || text[i] > '9') { return false; }
      while (i < text.size() && text[i] >= '0' && text[i] <= '9') { ++i; }
    }
    if (i < text.size() && text[i] == '.') {
      const size_t start = ++i;
      while (i < text.size() && text[i] >= '0' && text[i] <= '9') { ++i; }
      if (i == start) { return false; }
    }
    if (i < text.size() && (text[i] == 'e' || text[i] == 'E')) {
      ++i;
      if (i < text.size() && (text[i] == '+' || text[i] == '-')) { ++i; }
      const size_t start = i;
      while (i < text.size() && text[i] >= '0' && text[i] <= '9') { ++i; }
      if (i == start) { return false; }
    }
    return i == text.size();
  }
  const std::string &text_;
  size_t pos_ = 0;
  const char *error_ = "invalid JSONL object";
  rapidjson::Reader reader_;
};

std::string file_unique_name(const std::string &name, const std::vector<FileColumn> &columns)
{
  const std::string base = name.empty() ? "column" + std::to_string(columns.size() + 1) : name;
  std::string candidate = base;
  for (size_t suffix = 2;; ++suffix) {
    bool found = false;
    for (const auto &column : columns) { found |= file_lower(column.name) == file_lower(candidate); }
    if (!found) { return candidate; }
    candidate = base + "__" + std::to_string(suffix);
  }
}

void file_pack(std::string &out, const std::string &part)
{
  const uint32_t size = static_cast<uint32_t>(part.size());
  for (int i = 0; i < 4; ++i) { out.push_back(static_cast<char>(size >> (8 * i))); }
  out.append(part);
}

bool file_unpack(const ObString &in, size_t &pos, std::string &part)
{
  if (pos + 4 > static_cast<size_t>(in.length())) { return false; }
  uint32_t size = 0;
  for (int i = 0; i < 4; ++i) { size |= static_cast<uint32_t>(static_cast<unsigned char>(in.ptr()[pos++])) << (8 * i); }
  if (size > file_max_record || size > static_cast<size_t>(in.length()) - pos) { return false; }
  part.assign(in.ptr() + pos, size);
  pos += size;
  return true;
}
} // namespace

FileScanReader::FileScanReader() : file_(nullptr), options_(), names_(), line_(1), rows_(0) {}
FileScanReader::~FileScanReader() { close(); }

const char *FileScanReader::type_name(FileColumnType type)
{
  static const char *names[] = {"NULL", "BIGINT", "DOUBLE", "BOOLEAN", "VARCHAR", "DATE", "DATETIME"};
  return names[static_cast<int>(type)];
}

bool FileScanReader::parse_boolean(const std::string &text, bool &value)
{
  if (text.size() != 4 && text.size() != 5) { return false; }
  const std::string lower = file_lower(text);
  if (lower != "true" && lower != "false") { return false; }
  value = lower == "true";
  return true;
}

bool FileScanReader::parse_int64(const std::string &text, int64_t &value)
{
  bool integral = false;
  if (!file_number(text, integral) || !integral) { return false; }
  const char *begin = text.data() + (text[0] == '+');
  const char *end = text.data() + text.size();
  int64_t parsed = 0;
  const auto result = std::from_chars(begin, end, parsed, 10);
  if (result.ec != std::errc() || result.ptr != end) { return false; }
  value = parsed;
  return true;
}

bool FileScanReader::parse_double(const std::string &text, double &value)
{
  bool integral = false;
  if (!file_number(text, integral)) { return false; }
  const char *begin = text.data() + (text[0] == '+');
  const char *end = text.data() + text.size();
  double parsed = 0;
  const auto result = fast_float::from_chars(begin, end, parsed);
  if (result.ec != std::errc() || result.ptr != end || !std::isfinite(parsed)) { return false; }
  value = parsed;
  return true;
}

FileColumnType FileScanReader::classify(const std::string &text)
{
  bool boolean = false, integral = false;
  int64_t integer = 0;
  double floating = 0;
  if (parse_boolean(text, boolean)) { return FileColumnType::BOOLEAN; }
  if (file_number(text, integral)) {
    // An out-of-range integer is text, never a silently rounded DOUBLE.
    if (integral) { return parse_int64(text, integer) ? FileColumnType::BIGINT : FileColumnType::VARCHAR; }
    return parse_double(text, floating) ? FileColumnType::DOUBLE : FileColumnType::VARCHAR;
  }
  if (file_date(text, false)) { return FileColumnType::DATE; }
  if (file_date(text, true)) { return FileColumnType::DATETIME; }
  return FileColumnType::VARCHAR;
}

FileColumnType FileScanReader::widen(FileColumnType left, FileColumnType right)
{
  if (left == FileColumnType::NULL_VALUE) { return right; }
  if (right == FileColumnType::NULL_VALUE || left == right) { return left; }
  if ((left == FileColumnType::DATE && right == FileColumnType::DATETIME)
      || (right == FileColumnType::DATE && left == FileColumnType::DATETIME)) { return FileColumnType::DATETIME; }
  const auto numeric = [](FileColumnType t) { return t == FileColumnType::BIGINT || t == FileColumnType::DOUBLE || t == FileColumnType::BOOLEAN; };
  if (numeric(left) && numeric(right)) {
    return left == FileColumnType::DOUBLE || right == FileColumnType::DOUBLE ? FileColumnType::DOUBLE : FileColumnType::BIGINT;
  }
  return FileColumnType::VARCHAR;
}

std::string FileScanReader::fingerprint(const struct stat &status)
{
  return std::to_string(status.st_dev) + ":" + std::to_string(status.st_ino) + ":"
      + std::to_string(status.st_size) + ":" + std::to_string(status.st_mtim.tv_sec) + ":"
      + std::to_string(status.st_mtim.tv_nsec) + ":" + std::to_string(status.st_ctim.tv_sec) + ":"
      + std::to_string(status.st_ctim.tv_nsec);
}

int FileScanReader::fail(int code, const char *message)
{
  const int ret = code;
  const std::string diagnostic = "file_sql: " + options_.path + ": line " + std::to_string(record_line_) + ": column " + std::to_string(column_) + ": " + message;
  LOG_WARN("file scan failed", K(code), "diagnostic", diagnostic.c_str());
  // Preserve the original error code (including overflow/file-change errors)
  // while attaching file-local diagnostics rather than a generic errno message.
  OB_LOGGER.log_user_message(ObLogger::USER_ERROR, code, "%s", diagnostic.c_str());
  return code;
}

int FileScanReader::validate_path(const ObString &root, const std::string &path,
                                 std::string &canonical, bool pattern)
{
  if (root.empty() || root.case_compare("NULL") == 0 || path.empty()
      || path.size() >= PATH_MAX || path.find('\0') != std::string::npos
      || path.find("://") != std::string::npos) { return OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS; }
  char root_buffer[PATH_MAX];
  const std::string root_text(root.ptr(), root.length());
  if (::realpath(root_text.c_str(), root_buffer) == nullptr) { return OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS; }
  std::string checked = path;
  std::string suffix;
  if (pattern) {
    const size_t wildcard = path.find_first_of("*?[");
    const size_t slash = wildcard == std::string::npos ? path.rfind('/') : path.rfind('/', wildcard);
    checked = slash == std::string::npos ? "." : slash == 0 ? "/" : path.substr(0, slash);
    suffix = slash == std::string::npos ? path : path.substr(slash + 1);
    // A wildcard must never conceal a parent-directory escape. Literal parents
    // are canonicalized before expansion; traversal in the suffix is rejected.
    size_t begin = 0;
    while (begin <= suffix.size()) {
      const size_t end = suffix.find('/', begin);
      if (suffix.substr(begin, end == std::string::npos ? end : end - begin) == "..") {
        return OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS;
      }
      if (end == std::string::npos) { break; }
      begin = end + 1;
    }
  }
  char path_buffer[PATH_MAX];
  while (::realpath(checked.c_str(), path_buffer) == nullptr) {
    if (!pattern || (errno != ENOENT && errno != ENOTDIR) || checked == "/" || checked == ".") {
      return OB_FILE_NOT_EXIST;
    }
    // A non-existing literal parent means an empty glob, but its nearest
    // existing ancestor must still be checked against secure_file_priv.
    const size_t slash = checked.rfind('/');
    const std::string component = slash == std::string::npos ? checked : checked.substr(slash + 1);
    if (component == "..") { return OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS; }
    suffix = component + (suffix.empty() ? "" : "/") + suffix;
    checked = slash == std::string::npos ? "." : slash == 0 ? "/" : checked.substr(0, slash);
  }
  const std::string allowed(root_buffer), actual(path_buffer);
  if (allowed != "/" && actual != allowed
      && (actual.size() <= allowed.size() || actual.compare(0, allowed.size(), allowed) != 0 || actual[allowed.size()] != '/')) {
    return OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS;
  }
  canonical = actual + (pattern ? (actual == "/" ? "" : "/") + suffix : "");
  return OB_SUCCESS;
}


int FileScanReader::discover(const std::string &root, const std::string &pattern,
                              std::vector<std::string> &files)
{
  files.clear();
  const ObString allowed(static_cast<int32_t>(root.size()), root.data());
  std::string canonical;
  int ret = validate_path(allowed, pattern, canonical, true);
  if (ret != OB_SUCCESS) { return ret; }
  const size_t wildcard = canonical.find_first_of("*?[");
  const size_t slash = wildcard == std::string::npos ? canonical.rfind('/') : canonical.rfind('/', wildcard);
  const std::string base = slash == 0 ? "/" : canonical.substr(0, slash);
  std::vector<std::string> parts;
  size_t begin = slash + 1;
  while (begin < canonical.size()) {
    size_t end = canonical.find('/', begin);
    if (end == std::string::npos) { end = canonical.size(); }
    if (end != begin && canonical.substr(begin, end - begin) != ".") { parts.push_back(canonical.substr(begin, end - begin)); }
    begin = end + 1;
  }
  if (parts.empty()) { return OB_SUCCESS; }
  struct Pending { std::string path; size_t part; size_t depth; };
  std::vector<Pending> pending{{base, 0, 0}};
  std::set<std::string> visited;
  std::set<std::string> matches;
  size_t entries = 0, bytes = 0, work_bytes = base.size() + sizeof(Pending);
  struct CloseDirectory { void operator()(DIR *dir) const { if (dir) { ::closedir(dir); } } };
  while (!pending.empty()) {
    if ((ret = THIS_WORKER.check_status()) != OB_SUCCESS) { return ret; }
    Pending current = std::move(pending.back()); pending.pop_back();
    if (current.depth > 64 || pending.size() > 16384 || visited.size() >= 65536) { return OB_SIZE_OVERFLOW; }
    if (!visited.insert(current.path + '\0' + std::to_string(current.part)).second) { continue; }
    work_bytes += current.path.size() + 96;
    if (work_bytes > file_max_record) { return OB_SIZE_OVERFLOW; }
    const bool recursive = parts[current.part] == "**";
    if (recursive && current.part + 1 < parts.size()) {
      work_bytes += current.path.size() + sizeof(Pending);
      if (work_bytes > file_max_record) { return OB_SIZE_OVERFLOW; }
      pending.push_back({current.path, current.part + 1, current.depth});
    }
    std::string verified;
    ret = validate_path(allowed, current.path, verified);
    if (ret == OB_FILE_NOT_EXIST) { continue; }
    if (ret != OB_SUCCESS) { return ret; }
    const int fd = ::open(verified.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) {
      if (errno == ENOENT || errno == ENOTDIR) { continue; }
      return errno == EACCES ? OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS : OB_IO_ERROR;
    }
    DIR *opened = ::fdopendir(fd);
    if (opened == nullptr) { ::close(fd); return OB_IO_ERROR; }
    std::unique_ptr<DIR, CloseDirectory> dir(opened);
    for (;;) {
      errno = 0;
      const auto *entry = ::readdir(dir.get());
      if (entry == nullptr) { if (errno != 0) { return OB_IO_ERROR; } break; }
      if (++entries > 65536) { return OB_SIZE_OVERFLOW; }
      if ((entries & 255) == 0 && (ret = THIS_WORKER.check_status()) != OB_SUCCESS) { return ret; }
      const std::string name(entry->d_name);
      if (name == "." || name == ".." || (recursive ? name[0] == '.' : ::fnmatch(parts[current.part].c_str(), name.c_str(), FNM_PERIOD) != 0)) { continue; }
      const std::string path = verified + (verified == "/" ? "" : "/") + name;
      if (path.size() >= PATH_MAX) { return OB_SIZE_OVERFLOW; }
      struct stat status;
      if (::fstatat(::dirfd(dir.get()), name.c_str(), &status, AT_SYMLINK_NOFOLLOW) != 0) { return OB_IO_ERROR; }
      if (S_ISDIR(status.st_mode)) {
        if (recursive || current.part + 1 < parts.size()) {
          work_bytes += path.size() + sizeof(Pending);
          if (pending.size() >= 16384 || work_bytes > file_max_record) { return OB_SIZE_OVERFLOW; }
          pending.push_back({path, recursive ? current.part : current.part + 1, current.depth + 1});
        }
      } else if (current.part + 1 == parts.size()) {
        // Symlink directories are never traversed. A file symlink must resolve
        // inside secure_file_priv, just like the read_* entry points.
        std::string file;
        if (S_ISLNK(status.st_mode)) {
          ret = validate_path(allowed, path, file);
          if (ret == OB_FILE_NOT_EXIST) { continue; }
          if (ret != OB_SUCCESS) { return ret; }
          if (::stat(file.c_str(), &status) != 0) { return OB_IO_ERROR; }
        } else { file = path; }
        if (S_ISREG(status.st_mode) && matches.insert(file).second) {
          bytes += file.size() + sizeof(std::string);
          if (matches.size() > 16384 || bytes > file_max_record) { return OB_SIZE_OVERFLOW; }
        }
      }
    }
  }
  files.assign(matches.begin(), matches.end());
  return OB_SUCCESS;
}

void FileScanReader::close()
{
  parquet_.reset();
  if (file_ != nullptr) { ::fclose(file_); file_ = nullptr; }
  names_.clear();
  json_column_indices_.clear();
  schema_bytes_ = 0;
}

int FileScanReader::check_unchanged()
{
  if (options_.format == "glob") { return OB_SUCCESS; }
  struct stat descriptor, pathname;
  if (file_ == nullptr || ::fstat(::fileno(file_), &descriptor) != 0
      || ::stat(options_.path.c_str(), &pathname) != 0
      || fingerprint(descriptor) != options_.fingerprint || fingerprint(pathname) != options_.fingerprint) {
    return fail(OB_INVALID_DATA, "file changed after schema inference");
  }
  return OB_SUCCESS;
}

int FileScanReader::open(const FileScanOptions &options, const std::vector<int64_t> *projection)
{
  close();
  options_ = options;
  project_all_ = projection == nullptr;
  projection_ = projection ? *projection : std::vector<int64_t>();
  line_ = 1;
  record_line_ = 1;
  column_ = 1;
  rows_ = 0;
  if (options.format == "glob") {
    const int ret = discover(options.secure_root, options.path, names_);
    return ret == OB_SUCCESS ? ret : fail(ret, "glob discovery failed or exceeded its resource limit");
  }
  if (options.format != "csv" && options.format != "json" && options.format != "parquet" && options.format != "glob" && options.format != "copy") { return fail(OB_NOT_SUPPORTED, "unsupported file format"); }
  if (options.format == "csv" && (options.delimiter == '\0' || options.delimiter == '\r'
      || options.delimiter == '\n' || options.quote == '\0' || options.quote == '\r'
      || options.quote == '\n' || options.escape == '\0' || options.escape == '\r'
      || options.escape == '\n' || options.delimiter == options.quote
      || options.delimiter == options.escape)) {
    return fail(OB_INVALID_ARGUMENT, "invalid CSV delimiter, quote or escape");
  }
  const int fd = ::open(options.path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
  if (fd < 0) { return fail(OB_FILE_NOT_EXIST, "cannot open input file"); }
  struct stat status;
  if (::fstat(fd, &status) != 0 || !S_ISREG(status.st_mode)) { ::close(fd); return fail(OB_INVALID_ARGUMENT, "input is not a regular file"); }
  if (!options_.secure_root.empty()) {
    std::string opened_path;
    const std::string descriptor = "/proc/self/fd/" + std::to_string(fd);
    const int checked = validate_path(ObString(options_.secure_root.size(), options_.secure_root.data()), descriptor, opened_path);
    if (checked != OB_SUCCESS) { ::close(fd); return fail(checked, "opened input is outside secure_file_priv"); }
  }
  file_ = ::fdopen(fd, "rb");
  if (file_ == nullptr) { ::close(fd); return OB_IO_ERROR; }
  if (options_.fingerprint.empty()) { options_.fingerprint = fingerprint(status); }
  if (options_.format == "parquet") {
    int ret = check_unchanged();
    if (OB_SUCC(ret)) {
      parquet_.reset(new ParquetReader);
      ret = parquet_->open(file_, status.st_size, project_all_ ? nullptr : &projection_);
      if (ret != OB_SUCCESS) { return fail(ret, parquet_->error().c_str()); }
      if (!options_.columns.empty() && options_.columns.size() != parquet_->schema().size()) {
        return fail(OB_INVALID_DATA, "Parquet schema changed");
      }
      options_.columns = parquet_->schema();
    }
    return ret;
  }
  // Strip an optional UTF-8 BOM for both header modes.
  unsigned char bom[3];
  const size_t bom_size = ::fread(bom, 1, 3, file_);
  if (bom_size != 3 || bom[0] != 0xef || bom[1] != 0xbb || bom[2] != 0xbf) { ::rewind(file_); }
  int ret = check_unchanged();
  if (OB_SUCC(ret) && options_.format == "json") {
    for (size_t i = 0; i < options_.columns.size(); ++i) {
      schema_bytes_ += options_.columns[i].name.size() + sizeof(FileColumn);
      json_column_indices_.emplace(options_.columns[i].name, i);
    }
  }
  if (OB_SUCC(ret) && options_.format == "csv" && options_.header) {
    std::vector<FileCell> header;
    if (OB_FAIL(read_csv(header))) {
      if (ret == OB_ITER_END) { ret = fail(OB_INVALID_ARGUMENT, "CSV header is missing"); }
    } else {
      for (size_t i = 0; i < header.size(); ++i) {
        std::string name = header[i].text;
        if (i == 0 && name.compare(0, 3, "\xef\xbb\xbf") == 0) { name.erase(0, 3); }
        if (name.find('\0') != std::string::npos) { return fail(OB_INVALID_ARGUMENT, "NUL in CSV header"); }
        names_.push_back(name);
      }
    }
  }
  return ret;
}

int FileScanReader::rescan() {
  if (options_.format == "glob") { rows_ = 0; return OB_SUCCESS; }
  const FileScanOptions saved = options_;
  const auto projection = projection_;
  return open(saved, project_all_ ? nullptr : &projection);
}

int FileScanReader::read_csv(std::vector<FileCell> &cells)
{
  cells.clear();
  record_line_ = line_;
  column_ = 1;
  FileCell cell;
  bool in_quotes = false, quoted = false, after_quote = false, saw_record = false;
  size_t bytes = 0;
  for (;;) {
    if ((bytes & 4095) == 0) {
      const int status = THIS_WORKER.check_status();
      if (status != OB_SUCCESS) { return status; }
    }
    column_ = cells.size() + 1;
    const int c = ::fgetc(file_);
    if (::ferror(file_)) { return OB_IO_ERROR; }
    if (c == EOF && in_quotes) { return fail(OB_INVALID_ARGUMENT, "unterminated quoted CSV field"); }
    if (c == EOF && !saw_record && cells.empty() && cell.text.empty()) { return OB_ITER_END; }
    if (++bytes > file_max_record) { return fail(OB_SIZE_OVERFLOW, "CSV record exceeds 16 MiB"); }
    if (c != EOF) { saw_record = true; }
    if (in_quotes) {
      if (c == options_.escape && options_.escape != options_.quote) {
        const int next = ::fgetc(file_);
        if (next == EOF) { return fail(OB_INVALID_ARGUMENT, "incomplete CSV escape"); }
        if (++bytes > file_max_record) { return fail(OB_SIZE_OVERFLOW, "CSV record exceeds 16 MiB"); }
        if (next == '\n') { ++line_; }
        cell.text.push_back(static_cast<char>(next));
      } else if (c == options_.quote) {
        const int next = ::fgetc(file_);
        if (next == options_.quote && options_.escape == options_.quote) {
          if (++bytes > file_max_record) { return fail(OB_SIZE_OVERFLOW, "CSV record exceeds 16 MiB"); }
          cell.text.push_back(options_.quote);
        }
        else { if (next != EOF) { ::ungetc(next, file_); } in_quotes = false; after_quote = true; }
      } else {
        cell.text.push_back(static_cast<char>(c));
        if (c == '\n') { ++line_; }
      }
    } else if (c == EOF || c == options_.delimiter || c == '\n' || c == '\r') {
      if (!file_utf8(cell.text)) { return fail(OB_INVALID_ARGUMENT, "invalid UTF-8"); }
      cell.is_null = !quoted && (cell.text.empty() || cell.text == options_.null_string);
      if (cells.size() >= file_max_columns) { return fail(OB_SIZE_OVERFLOW, "too many columns"); }
      cells.push_back(cell);
      cell = FileCell(); quoted = false; after_quote = false;
      if (c != options_.delimiter) {
        if (c == '\r') { const int next = ::fgetc(file_); if (next != '\n' && next != EOF) { ::ungetc(next, file_); } }
        if (c != EOF) { ++line_; }
        return OB_SUCCESS;
      }
    } else if (c == options_.quote && cell.text.empty() && !after_quote) {
      quoted = true; in_quotes = true;
    } else if (c == options_.quote) {
      return fail(OB_INVALID_ARGUMENT, "quote inside unquoted CSV field");
    } else if (after_quote) {
      return fail(OB_INVALID_ARGUMENT, "unexpected characters after closing CSV quote");
    } else {
      cell.text.push_back(static_cast<char>(c));
    }
  }
}

int FileScanReader::read_json_record(std::string &record)
{
  for (;;) {
    const int record_status = THIS_WORKER.check_status();
    if (record_status != OB_SUCCESS) { return record_status; }
    record.clear();
    record_line_ = line_; column_ = 1;
    int c = 0;
    while ((c = ::fgetc(file_)) != EOF && c != '\n' && c != '\r') {
      if ((record.size() & 4095) == 0) {
        const int status = THIS_WORKER.check_status();
        if (status != OB_SUCCESS) { return status; }
      }
      if (record.size() >= file_max_record) { return fail(OB_SIZE_OVERFLOW, "JSONL record exceeds 16 MiB"); }
      record.push_back(static_cast<char>(c));
    }
    if (::ferror(file_)) { return OB_IO_ERROR; }
    if (c == '\r') { const int next = ::fgetc(file_); if (next != '\n' && next != EOF) { ::ungetc(next, file_); } }
    if (c != EOF) { ++line_; }
    if (c == EOF && record.empty()) { return OB_ITER_END; }
    if (record.find_first_not_of(" \t\r") == std::string::npos) { continue; }
    const auto nul = record.find('\0');
    if (nul != std::string::npos) { column_ = nul + 1; return fail(OB_INVALID_ARGUMENT, "unescaped NUL in JSONL record"); }
    if (!file_utf8(record)) { return fail(OB_INVALID_ARGUMENT, "invalid UTF-8 in JSONL record"); }
    return OB_SUCCESS;
  }
}

int FileScanReader::read_json(std::vector<FileCell> &cells, bool inference)
{
  std::string record;
  int ret = read_json_record(record);
  if (OB_FAIL(ret)) { return ret; }
  FlatJsonFileParser parser(record);
  std::vector<JsonFileField> fields;
  if (OB_FAIL(parser.parse(fields))) {
    column_ = parser.column(); return fail(ret, parser.error());
  }
  // Discover schema before allocating the row, so fields first seen on this
  // line also have slots. A late field is nullable because prior rows lack it.
  for (const auto &field : fields) {
    if (json_column_indices_.find(field.name) == json_column_indices_.end()) {
      if (!inference) { return fail(OB_INVALID_DATA, "JSONL schema changed after inference"); }
      if (options_.columns.size() >= file_max_columns || schema_bytes_ + field.name.size() + sizeof(FileColumn) > file_max_record) {
        return fail(OB_SIZE_OVERFLOW, "JSONL schema exceeds field count or byte limit");
      }
      for (const auto &existing : options_.columns) {
        if (ObCharset::case_insensitive_equal(ObString(existing.name.size(), existing.name.data()),
                                              ObString(field.name.size(), field.name.data()))) {
          return fail(OB_INVALID_ARGUMENT, "JSONL field names collide under SQL identifier collation");
        }
      }
      FileColumn column; column.name = field.name; column.nullable = rows_ > 0;
      schema_bytes_ += field.name.size() + sizeof(FileColumn);
      json_column_indices_.emplace(field.name, options_.columns.size());
      options_.columns.push_back(std::move(column));
    }
  }
  cells.assign(options_.columns.size(), FileCell());
  for (auto &field : fields) {
    const size_t index = json_column_indices_.find(field.name)->second;
    if (inference && !field.cell.is_null) {
      auto &column = options_.columns[index];
      column.type = widen(column.type, field.type);
      column.max_length = std::max(column.max_length, static_cast<int32_t>(field.cell.text.size()));
      if (field.type == FileColumnType::DATETIME && field.cell.text.size() > 19) {
        column.fractional_scale = std::max<uint8_t>(column.fractional_scale, field.cell.text.size() - 20);
      }
    }
    cells[index] = std::move(field.cell);
  }
  if (inference) {
    for (size_t i = 0; i < cells.size(); ++i) { options_.columns[i].nullable |= cells[i].is_null; }
  }
  ++rows_;
  return OB_SUCCESS;
}

int FileScanReader::next(std::vector<FileCell> &cells)
{
  int ret = check_unchanged();
  if (OB_SUCC(ret)) {
    if (options_.format == "glob") {
      if (rows_ == static_cast<int64_t>(names_.size())) { ret = OB_ITER_END; }
      else { cells.assign(1, FileCell()); cells[0].text = names_[rows_++]; cells[0].is_null = false; }
    } else if (options_.format == "csv") {
      if (OB_FAIL(read_csv(cells))) {
      } else if (cells.size() != options_.columns.size()) { ret = fail(OB_INVALID_ARGUMENT, "CSV field count does not match header/schema"); }
    } else if (options_.format == "json") { ret = read_json(cells, false); }
    else if (options_.format == "parquet") {
      ret = parquet_->next(cells);
      if (ret != OB_SUCCESS && ret != OB_ITER_END) { ret = fail(ret, parquet_->error().c_str()); }
    } else { ret = OB_NOT_SUPPORTED; }
  }
  if (ret == OB_ITER_END) { const int checked = check_unchanged(); if (checked != OB_SUCCESS) { ret = checked; } }
  return ret;
}

int FileScanReader::infer(FileScanOptions &options)
{
  // Inference is a fresh pass, even when the caller reuses a previous result.
  options.columns.clear();
  options.fingerprint.clear();
  if (options.format == "glob") {
    std::string verified;
    const int ret = validate_path(ObString(options.secure_root.size(), options.secure_root.data()),
                                  options.path, verified, true);
    if (ret != OB_SUCCESS) { return ret; }
    options.path = verified;
    options.fingerprint = "glob";
    FileColumn column; column.name = "file"; column.type = FileColumnType::VARCHAR;
    column.max_length = PATH_MAX; options.columns.push_back(column);
    return OB_SUCCESS;
  }
  FileScanReader reader;
  int ret = reader.open(options);
  if (OB_FAIL(ret)) { return ret; }
  options.fingerprint = reader.options_.fingerprint;
  std::vector<FileCell> cells;
  if (options.format == "parquet") {
    options.columns = reader.options_.columns;
    return reader.check_unchanged();
  }
  if (options.format == "csv") {
    for (const auto &name : reader.names_) { FileColumn col; col.name = file_unique_name(name, options.columns); options.columns.push_back(col); }
    while (OB_SUCC(ret) && OB_SUCC(ret = reader.read_csv(cells))) {
      if (options.columns.empty()) {
        for (size_t i = 0; i < cells.size(); ++i) { FileColumn col; col.name = "column" + std::to_string(i + 1); options.columns.push_back(col); }
      }
      if (cells.size() != options.columns.size()) { ret = reader.fail(OB_INVALID_ARGUMENT, "CSV field count does not match header/schema"); }
      else {
        for (size_t i = 0; i < cells.size(); ++i) {
          options.columns[i].nullable |= cells[i].is_null;
          if (!cells[i].is_null) {
            options.columns[i].max_length = std::max(options.columns[i].max_length,
                                                     static_cast<int32_t>(cells[i].text.size()));
            const auto type = classify(cells[i].text);
            options.columns[i].type = widen(options.columns[i].type, type);
            if (type == FileColumnType::DATETIME && cells[i].text.size() > 19) {
              options.columns[i].fractional_scale = std::max<uint8_t>(
                  options.columns[i].fractional_scale, cells[i].text.size() - 20);
            }
          }
        }
      }
    }
  } else if (options.format == "json") {
    while (OB_SUCC(ret) && OB_SUCC(ret = reader.read_json(cells, true))) {}
    options.columns = reader.options_.columns;
  } else { ret = OB_NOT_SUPPORTED; }
  if (ret == OB_ITER_END) { ret = reader.check_unchanged(); }
  if (OB_SUCC(ret) && options.columns.empty() && (options.format != "json" || reader.rows_ == 0)) { ret = reader.fail(OB_INVALID_ARGUMENT, "no columns could be inferred"); }
  if (OB_SUCC(ret)) {
    for (auto &column : options.columns) {
      if (column.type == FileColumnType::NULL_VALUE) { column.nullable = true; }
      if (column.type != FileColumnType::DATETIME) { column.fractional_scale = 0; }
      if (column.type != FileColumnType::VARCHAR) { column.max_length = 0; }
    }
  }
  return ret;
}

bool FileScanReader::is_encoded(const ObString &bytes)
{
  return bytes.length() >= 4 && std::memcmp(bytes.ptr(), "FSC2", 4) == 0;
}

int FileScanReader::next_batch(std::vector<std::vector<FileCell>> &rows, size_t max_rows)
{
  rows.clear();
  if (max_rows == 0 || max_rows > 1024) { return OB_INVALID_ARGUMENT; }
  int ret = OB_SUCCESS;
  size_t bytes = 0;
  while (rows.size() < max_rows && bytes < file_max_batch_bytes) {
    std::vector<FileCell> row;
    if (OB_FAIL(next(row))) { break; }
    for (const auto &cell : row) { bytes += cell.text.size() + sizeof(FileCell); }
    rows.push_back(std::move(row));
  }
  return ret == OB_ITER_END && !rows.empty() ? OB_SUCCESS : ret;
}

int FileScanReader::encode(const FileScanOptions &options, ObIAllocator &allocator, ObString &encoded)
{
  std::string bytes("FSC2");
  file_pack(bytes, options.path); file_pack(bytes, options.format); file_pack(bytes, options.fingerprint);
  file_pack(bytes, options.null_string);
  if (options.format == "glob") { file_pack(bytes, options.secure_root); }
  bytes.push_back(options.header); bytes.push_back(options.delimiter); bytes.push_back(options.quote); bytes.push_back(options.escape);
  file_pack(bytes, std::to_string(options.columns.size()));
  for (const auto &column : options.columns) {
    file_pack(bytes, column.name); bytes.push_back(static_cast<char>(column.type)); bytes.push_back(column.nullable); bytes.push_back(column.fractional_scale); file_pack(bytes, std::to_string(column.max_length));
  }
  if (bytes.size() > file_max_record) { return OB_SIZE_OVERFLOW; }
  return ob_write_string(allocator, ObString(static_cast<int32_t>(bytes.size()), bytes.data()), encoded);
}

int FileScanReader::decode(const ObString &encoded, FileScanOptions &options)
{
  size_t pos = 4;
  if (encoded.length() < 4 || std::memcmp(encoded.ptr(), "FSC2", 4) != 0
      || !file_unpack(encoded, pos, options.path) || !file_unpack(encoded, pos, options.format)
      || !file_unpack(encoded, pos, options.fingerprint) || !file_unpack(encoded, pos, options.null_string)
      || pos + 4 > static_cast<size_t>(encoded.length())) { return OB_INVALID_DATA; }
  if (options.format == "glob" && (!file_unpack(encoded, pos, options.secure_root)
      || options.secure_root.empty() || options.secure_root.find('\0') != std::string::npos)) { return OB_INVALID_DATA; }
  if (pos + 4 > static_cast<size_t>(encoded.length())) { return OB_INVALID_DATA; }
  const unsigned char header = encoded.ptr()[pos++];
  if (header > 1) { return OB_INVALID_DATA; }
  options.header = header != 0; options.delimiter = encoded.ptr()[pos++];
  options.quote = encoded.ptr()[pos++]; options.escape = encoded.ptr()[pos++];
  std::string count_text;
  if (!file_unpack(encoded, pos, count_text)) { return OB_INVALID_DATA; }
  char *end = nullptr;
  const long count = std::strtol(count_text.c_str(), &end, 10);
  if (end != count_text.c_str() + count_text.size() || count < 0 || count > static_cast<long>(file_max_columns)) { return OB_INVALID_DATA; }
  if ((options.format != "csv" && options.format != "json" && options.format != "parquet" && options.format != "glob" && options.format != "copy")
      || options.path.empty() || options.fingerprint.empty()
      || options.delimiter == '\0' || options.delimiter == '\n' || options.delimiter == '\r'
      || options.quote == '\0' || options.quote == '\n' || options.quote == '\r'
      || options.escape == '\0' || options.escape == '\n' || options.escape == '\r') { return OB_INVALID_DATA; }
  options.columns.clear();
  std::set<std::string> names;
  for (long i = 0; i < count; ++i) {
    FileColumn column;
    if (!file_unpack(encoded, pos, column.name) || pos + 3 > static_cast<size_t>(encoded.length())) { return OB_INVALID_DATA; }
    const unsigned char type = encoded.ptr()[pos++];
    const unsigned char nullable = encoded.ptr()[pos++];
    const unsigned char scale = encoded.ptr()[pos++];
    std::string length_text;
    int64_t max_length = 0;
    if (!file_unpack(encoded, pos, length_text) || !parse_int64(length_text, max_length)
        || max_length < 0 || max_length > file_max_record
        || (type != static_cast<unsigned char>(FileColumnType::VARCHAR) && max_length != 0)) {
      return OB_INVALID_DATA;
    }
    if ((options.format != "copy" && column.name.empty()) || !file_utf8(column.name)
        || type > static_cast<unsigned char>(FileColumnType::DATETIME) || nullable > 1
        || scale > 6 || (type != static_cast<unsigned char>(FileColumnType::DATETIME) && scale != 0)
        || (options.format != "copy" && !names.insert(file_lower(column.name)).second)) { return OB_INVALID_DATA; }
    column.type = static_cast<FileColumnType>(type); column.nullable = nullable != 0; column.fractional_scale = scale; column.max_length = max_length;
    options.columns.push_back(column);
  }
  return pos == static_cast<size_t>(encoded.length()) ? OB_SUCCESS : OB_INVALID_DATA;
}


int FileCsvWriter::validate_options(const FileScanOptions &o)
{
  if (o.delimiter == 0 || o.quote == 0 || o.escape == 0
      || o.delimiter == o.quote || o.delimiter == o.escape
      || o.delimiter == '\r' || o.delimiter == '\n' || o.quote == '\r'
      || o.quote == '\n' || o.escape == '\r' || o.escape == '\n'
      || o.null_string.size() > file_max_record) { return OB_INVALID_ARGUMENT; }
  for (char c : o.null_string) {
    if (c == 0 || c == o.delimiter || c == o.quote || c == '\r' || c == '\n') { return OB_INVALID_ARGUMENT; }
  }
  return OB_SUCCESS;
}

int FileCsvWriter::validate_output(const ObString &root, const std::string &path, std::string &canonical)
{
  if (path.empty() || path.size() >= PATH_MAX || path.find('\0') != std::string::npos
      || path.find("://") != std::string::npos || path.back() == '/') { return OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS; }
  const size_t slash = path.rfind('/');
  const std::string parent = slash == std::string::npos ? "." : slash == 0 ? "/" : path.substr(0, slash);
  const std::string name = slash == std::string::npos ? path : path.substr(slash + 1);
  if (name == "." || name == "..") { return OB_ERR_NO_PRIV_DIRECT_PATH_ACCESS; }
  std::string checked;
  const int ret = FileScanReader::validate_path(root, parent, checked);
  if (ret != OB_SUCCESS) { return ret; }
  struct stat status;
  if (::stat(checked.c_str(), &status) != 0 || !S_ISDIR(status.st_mode)) { return OB_INVALID_ARGUMENT; }
  canonical = checked + (checked == "/" ? "" : "/") + name;
  return canonical.size() < PATH_MAX ? OB_SUCCESS : OB_SIZE_OVERFLOW;
}

void FileCsvWriter::abort()
{
  if (output_ >= 0) { ::close(output_); output_ = -1; }
  if (directory_ >= 0) {
    if (!temporary_.empty()) { ::unlinkat(directory_, temporary_.c_str(), 0); }
    ::close(directory_); directory_ = -1;
  }
  temporary_.clear();
}

int FileCsvWriter::begin(const FileScanOptions &options, const ObString &root)
{
  abort();
  int ret = validate_options(options);
  std::string canonical;
  if (ret != OB_SUCCESS || (ret = validate_output(root, options.path, canonical)) != OB_SUCCESS) { return ret; }
  options_ = options;
  options_.secure_root.assign(root.ptr(), root.length());
  const size_t slash = canonical.rfind('/'); parent_ = slash == 0 ? "/" : canonical.substr(0, slash); name_ = canonical.substr(slash + 1);
  directory_ = ::open(parent_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
  if (directory_ < 0) { return OB_IO_ERROR; }
  std::string actual_directory;
  ret = FileScanReader::validate_path(root, "/proc/self/fd/" + std::to_string(directory_), actual_directory);
  if (ret != OB_SUCCESS) { abort(); return ret; }
  struct stat status;
  if (::fstatat(directory_, name_.c_str(), &status, AT_SYMLINK_NOFOLLOW) == 0) { abort(); return OB_FILE_ALREADY_EXIST; }
  if (errno != ENOENT) { abort(); return OB_IO_ERROR; }
  static std::atomic<uint64_t> serial{0};
  for (int attempt = 0; attempt < 100; ++attempt) {
    temporary_ = ".seekdb-copy-" + std::to_string(::getpid()) + "-" + std::to_string(++serial);
    output_ = ::openat(directory_, temporary_.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (output_ >= 0) { return OB_SUCCESS; }
    if (errno != EEXIST) { temporary_.clear(); abort(); return OB_IO_ERROR; }
  }
  temporary_.clear(); abort(); return OB_IO_ERROR;
}

int FileCsvWriter::row(const std::vector<FileCell> &cells)
{
  if (output_ < 0 || cells.empty() || cells.size() > file_max_columns) { return OB_INVALID_ARGUMENT; }
  std::string bytes;
  for (size_t i = 0; i < cells.size(); ++i) {
    if (i) { bytes.push_back(options_.delimiter); }
    const auto &cell = cells[i];
    if (cell.is_null) { bytes += options_.null_string; }
    else {
      if (!file_utf8(cell.text) || cell.text.size() > file_max_record) { return OB_INVALID_DATA; }
      // Quote all non-NULL values: empty strings and literal NULL markers must
      // remain distinct from NULL when the result is read by read_csv.
      bytes.push_back(options_.quote);
      for (size_t j = 0; j < cell.text.size(); ++j) {
        if ((j & 4095) == 0) { const int status = THIS_WORKER.check_status(); if (status != OB_SUCCESS) { return status; } }
        const char c = cell.text[j];
        if (c == options_.quote || c == options_.escape) { bytes.push_back(options_.escape); }
        bytes.push_back(c);
        if (bytes.size() > file_max_record) { return OB_SIZE_OVERFLOW; }
      }
      bytes.push_back(options_.quote);
    }
    if (bytes.size() > file_max_record) { return OB_SIZE_OVERFLOW; }
  }
  bytes.push_back('\n');
  size_t pos = 0;
  while (pos < bytes.size()) {
    const ssize_t size = ::write(output_, bytes.data() + pos, bytes.size() - pos);
    if (size < 0 && errno == EINTR) { continue; }
    if (size <= 0) { return OB_IO_ERROR; }
    pos += size;
  }
  return OB_SUCCESS;
}

int FileCsvWriter::finish()
{
  if (output_ < 0 || directory_ < 0) { return OB_NOT_INIT; }
  int ret = THIS_WORKER.check_status();
  std::string canonical;
  if (ret == OB_SUCCESS) {
    ret = validate_output(ObString(options_.secure_root.size(), options_.secure_root.data()), options_.path, canonical);
  }
  struct stat opened, current;
  if (ret == OB_SUCCESS && (::fstat(directory_, &opened) != 0 || ::stat(parent_.c_str(), &current) != 0
      || opened.st_dev != current.st_dev || opened.st_ino != current.st_ino)) { ret = OB_INVALID_DATA; }
  if (ret == OB_SUCCESS && ::fsync(output_) != 0) { ret = OB_IO_ERROR; }
  const int close_ret = ::close(output_); output_ = -1;
  if (ret == OB_SUCCESS && close_ret != 0) { ret = OB_IO_ERROR; }
  if (ret == OB_SUCCESS && ::linkat(directory_, temporary_.c_str(), directory_, name_.c_str(), 0) != 0) {
    ret = errno == EEXIST ? OB_FILE_ALREADY_EXIST : OB_IO_ERROR;
  }
  abort();
  return ret;
}

} // namespace sql
} // namespace oceanbase
