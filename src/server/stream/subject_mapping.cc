// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/subject_mapping.h"

#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_split.h>

#include <algorithm>

#include "server/stream/protocol.h"

namespace dfly::stream {
namespace {
using namespace std;

bool Literal(string_view token) {
  return !token.empty() && ranges::all_of(token, [](unsigned char c) {
    return c > ' ' && c <= '~' && c != '*' && c != '>' && c != '.';
  });
}

bool Reserved(string_view token) {
  return token.empty() || token.front() == '$' || token == "_INBOX";
}

}  // namespace

absl::StatusOr<SubjectMapping> SubjectMapping::Parse(string_view expression) {
  const size_t sep = expression.find('=');
  if (sep == expression.npos || sep > kMaxSubject || expression.size() - sep - 1 > kMaxSubject)
    return absl::InvalidArgumentError("Expected a bounded source=destination NATS mapping");
  SubjectMapping mapping;
  mapping.source_ = absl::StrSplit(expression.substr(0, sep), '.');
  vector<size_t> wildcards;
  for (size_t i = 0; i < mapping.source_.size(); ++i) {
    const auto& token = mapping.source_[i];
    if (token == "*")
      wildcards.push_back(i);
    else if (!Literal(token) && !(token == ">" && i + 1 == mapping.source_.size()))
      return absl::InvalidArgumentError("Invalid NATS mapping source token");
  }
  const vector<string_view> dest = absl::StrSplit(expression.substr(sep + 1), '.');
  if (Reserved(mapping.source_.front()) || Reserved(dest.front()) || !Literal(dest.front()) ||
      dest.front().starts_with("{{") || (mapping.source_.back() == ">") != (dest.back() == ">"))
    return absl::InvalidArgumentError(
        "Expected a business subject prefix and matching tail wildcard");

  bool bucket = false;
  for (string_view token : dest) {
    Token output;
    string_view filter = "*";
    const bool partition = token.starts_with("{{partition(");
    if (partition || token.starts_with("{{wildcard(")) {
      if (!token.ends_with(")}}") || (partition && bucket))
        return absl::InvalidArgumentError("Expected one partition function in the NATS mapping");
      token.remove_prefix(partition ? 12 : 11);
      token.remove_suffix(3);
      const vector<string_view> args = absl::StrSplit(token, ',');
      if (!partition && args.size() != 1)
        return absl::InvalidArgumentError("wildcard requires one index");
      for (size_t i = 0; i < args.size(); ++i) {
        uint32_t n;
        if (!absl::SimpleAtoi(absl::StripAsciiWhitespace(args[i]), &n) || n == 0)
          return absl::InvalidArgumentError("Expected a positive NATS mapping argument");
        if (partition && i == 0) {
          if (n > INT32_MAX)
            return absl::InvalidArgumentError("NATS bucket count exceeds int32");
          output.buckets = n;
          mapping.bucket_index_ = mapping.destination_.size();
          bucket = true;
        } else {
          if (n > wildcards.size())
            return absl::InvalidArgumentError("NATS wildcard index exceeds source wildcards");
          output.positions.push_back(wildcards[n - 1]);
        }
      }
    } else {
      if ((!Literal(token) && !(token == ">" && mapping.destination_.size() + 1 == dest.size())) ||
          token.starts_with("{{"))
        return absl::InvalidArgumentError("Unsupported NATS mapping token");
      output.literal = token;
      filter = token;
    }
    if (!mapping.filter_.empty())
      mapping.filter_ += '.';
    mapping.filter_ += filter;
    mapping.destination_.push_back(std::move(output));
  }
  if (!bucket)
    return absl::InvalidArgumentError("Missing partition function in NATS mapping");
  return mapping;
}

string SubjectMapping::BucketFilter(uint32_t bucket) const {
  string filter;
  for (size_t i = 0; i < bucket_index_; ++i) {
    filter += destination_[i].literal.empty() ? "*" : destination_[i].literal;
    filter += '.';
  }
  filter += to_string(bucket);
  if (bucket_index_ + 1 < destination_.size())
    filter += ".>";
  return filter;
}

optional<uint32_t> SubjectMapping::MappedBucket(string_view subject) const {
  // Only transformed subjects and the fixed fallback subject are admitted in bucket mode.
  for (size_t i = 0; i < bucket_index_; ++i) {
    auto dot = subject.find('.');
    if (dot == subject.npos)
      return nullopt;
    subject.remove_prefix(dot + 1);
  }
  auto token = subject.substr(0, subject.find('.'));
  uint32_t bucket;
  if (!absl::SimpleAtoi(token, &bucket) || bucket >= buckets())
    return nullopt;
  return bucket;
}

absl::StatusOr<optional<SubjectMapping::Result>> SubjectMapping::Transform(
    string_view subject) const {
  const vector<string_view> tokens = absl::StrSplit(subject, '.');
  if (subject.size() > kMaxSubject || tokens.size() < source_.size() ||
      (tokens.size() != source_.size() && source_.back() != ">") || Reserved(tokens.front()) ||
      !ranges::all_of(tokens, Literal))
    return nullopt;
  for (size_t i = 0; i < source_.size(); ++i) {
    if (source_[i] != "*" && source_[i] != ">" && source_[i] != tokens[i])
      return nullopt;
  }

  Result result;
  for (const auto& token : destination_) {
    if (!result.subject.empty())
      result.subject += '.';
    if (token.buckets) {
      uint32_t hash = 2166136261u;
      auto add = [&](string_view bytes) {
        for (unsigned char byte : bytes)
          hash = (hash ^ byte) * 16777619u;
      };
      if (token.positions.empty())
        add(subject);
      else
        for (auto position : token.positions)
          add(tokens[position]);
      result.bucket = to_string(hash % token.buckets);
      result.subject += result.bucket;
    } else if (token.literal == ">") {
      result.subject += subject.substr(tokens[source_.size() - 1].data() - subject.data());
    } else {
      result.subject +=
          token.positions.empty() ? string_view(token.literal) : tokens[token.positions.front()];
    }
    if (result.subject.size() > kMaxSubject)
      return absl::InvalidArgumentError("Mapped NATS subject exceeds maximum length");
  }
  return result;
}

}  // namespace dfly::stream
