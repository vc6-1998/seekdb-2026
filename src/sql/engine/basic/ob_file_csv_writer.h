// Copyright (c) 2025 OceanBase. Apache-2.0.
#pragma once
#include "sql/engine/basic/ob_file_scan_utils.h"
namespace oceanbase { namespace sql {
// Writes one bounded CSV row at a time to a private same-directory temporary
// file. Publication is atomic and never replaces an existing destination.
class FileCsvWriter {
public:
  FileCsvWriter() = default;
  ~FileCsvWriter() { abort(); }
  static int validate_output(const common::ObString &root, const std::string &path, std::string &canonical);
  static int validate_options(const FileScanOptions &options);
  int begin(const FileScanOptions &options, const common::ObString &root);
  int row(const std::vector<FileCell> &cells);
  int finish();
  void abort();
private:
  FileScanOptions options_;
  std::string parent_, name_, temporary_;
  int directory_ = -1, output_ = -1;
  FileCsvWriter(const FileCsvWriter &) = delete;
  FileCsvWriter &operator=(const FileCsvWriter &) = delete;
};
} }
