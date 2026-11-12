// Copyright (c) 2025 OceanBase. Apache-2.0.
#pragma once
#include <cstdio>
#include <memory>
#include <string>
#include <vector>
#include <cstdint>
namespace oceanbase { namespace sql {
struct FileColumn;
struct FileCell;
// Flat primitive Parquet reader. Owns bounded metadata, dictionaries and one
// page per projected column; the caller owns and verifies the input descriptor.
class ParquetReader {
public:
  ParquetReader();
  ~ParquetReader();
  int open(FILE *file, int64_t size, const std::vector<int64_t> *projection);
  int next(std::vector<FileCell> &cells);
  const std::vector<FileColumn> &schema() const;
  const std::string &error() const;
private:
  struct State;
  std::unique_ptr<State> state_;
  ParquetReader(const ParquetReader &) = delete;
  ParquetReader &operator=(const ParquetReader &) = delete;
};
} }
