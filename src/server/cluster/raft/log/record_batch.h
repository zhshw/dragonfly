// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/status/statusor.h>

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "server/cluster/raft/quorum/election.h"

namespace dfly::cluster::raft {

constexpr size_t kBatchHeaderSize = 61;
constexpr size_t kMaxBatchSize = 8 << 20;  // KafkaRaftClient.MAX_BATCH_SIZE_BYTES

struct BatchInfo {
  int64_t base_offset;
  LogPosition end;
  bool control;
  int64_t timestamp_ms = 0;
};

struct RecordView {
  int64_t offset;
  std::optional<std::string_view> key;
  std::optional<std::string_view> value;
};

struct ControlRecordValue {
  int16_t type;
  std::string_view value;
};

// Reads the size from the first 12 bytes, including the base offset and length fields.
absl::StatusOr<size_t> RecordBatchSize(std::string_view prefix);

// Validates one complete uncompressed magic-v2 KRaft batch, including CRC32C,
// record boundaries and contiguous offsets. Views borrow the caller's batch bytes.
absl::StatusOr<BatchInfo> DecodeRecordBatch(std::string_view batch,
                                            std::vector<RecordView>* records = nullptr);

absl::StatusOr<std::string> MakeDataBatch(int64_t offset, int32_t epoch, int64_t timestamp_ms,
                                          std::span<const std::string> values);

// Encode one record directly from value fragments into its final owned batch buffer.
absl::StatusOr<std::string> MakeSingleRecordBatch(int64_t offset, int32_t epoch,
                                                  int64_t timestamp_ms,
                                                  std::span<const std::string_view> value_parts);

// Plan and append a complete single-record batch without an intermediate buffer. Value parts
// must not alias output. A rejected batch leaves output unchanged, including any earlier batches.
// On success value_offset, if requested, locates the first value byte in the aggregate.
absl::StatusOr<size_t> SingleRecordBatchSize(size_t value_size);
absl::Status AppendSingleRecordBatch(int64_t offset, int32_t epoch, int64_t timestamp_ms,
                                     std::span<const std::string_view> value_parts,
                                     std::string* output, size_t* value_offset = nullptr);
absl::StatusOr<std::string> MakeControlBatch(int64_t offset, int32_t epoch, int64_t timestamp_ms,
                                             std::span<const ControlRecordValue> controls);
absl::StatusOr<std::string> MakeLeaderChangeBatch(
    int64_t offset, int32_t epoch, int64_t timestamp_ms, int32_t leader,
    std::span<const int32_t> voters, std::span<const int32_t> granting_voters,
    std::span<const ControlRecordValue> trailing = {});

absl::StatusOr<std::string> MakeSnapshotHeaderBatch(
    int32_t epoch, int64_t timestamp_ms, int64_t last_contained_log_timestamp,
    std::span<const ControlRecordValue> trailing = {});
absl::StatusOr<std::string> MakeSnapshotFooterBatch(int64_t offset, int32_t epoch,
                                                    int64_t timestamp_ms);

}  // namespace dfly::cluster::raft
