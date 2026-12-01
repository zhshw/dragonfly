// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/status/statusor.h>

#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace dfly::stream {

// Compiled account mapping for one queue. Logical bucket numbers stay stable across slot moves.
class SubjectMapping {
 public:
  struct Result {
    std::string subject;
    std::string bucket;
  };

  static absl::StatusOr<SubjectMapping> Parse(std::string_view expression);
  absl::StatusOr<std::optional<Result>> Transform(std::string_view subject) const;
  uint32_t buckets() const {
    return destination_[bucket_index_].buckets;
  }
  std::string BucketFilter(uint32_t bucket) const;
  std::optional<uint32_t> MappedBucket(std::string_view subject) const;
  const std::string& filter() const {
    return filter_;
  }

 private:
  struct Token {
    std::string literal;
    uint32_t buckets = 0;
    std::vector<size_t> positions;
  };

  std::vector<std::string> source_;
  std::vector<Token> destination_;
  std::string filter_;
  size_t bucket_index_ = 0;
};

}  // namespace dfly::stream
