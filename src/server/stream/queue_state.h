// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/status/status.h>

#include <chrono>
#include <map>
#include <set>

#include "server/stream/protocol.h"

namespace dfly::cluster::raft {
class PartitionLog;
}

namespace dfly::stream {

inline constexpr uint32_t kMaxAttempts = 5;
inline constexpr uint64_t kLogHeadroom = 64 << 10;

struct QueuePolicy {
  Resource resource;
  uint32_t lease_ms;
  uint32_t max_inflight;
  uint64_t max_log_bytes;
};

enum class Record : uint8_t {
  kInit = 1,
  kEnqueue,
  kLease,
  kAck,
  kExpire,
  kTrimPrefix,
  kReceiptPolicy,
  kPruneReceipts
};

struct ReceiptPolicy {
  uint32_t enqueue_ms = 0;
  uint32_t ack_ms = 0;
  uint32_t max_enqueue = 0;
  uint32_t max_ack = 0;

  bool Valid() const;
  bool FitsBudget(uint64_t disk_bytes) const;
  uint64_t SnapshotBudget() const;
  void Encode(std::string* output) const;
  static bool Decode(Reader* input, ReceiptPolicy* policy);
  bool operator==(const ReceiptPolicy&) const = default;
};

// Replicated millisecond clock: a new term resumes at the committed time, then advances
// with the local monotonic clock. Used for receipt windows and lease deadlines.
class ReceiptClock {
 public:
  using TimePoint = std::chrono::steady_clock::time_point;
  uint64_t Observe(int32_t epoch, uint64_t committed, TimePoint now);

 private:
  int32_t epoch_ = -1;
  uint64_t base_ = 0;
  TimePoint start_;
};

struct Message {
  int64_t offset;
  size_t body_offset;
  uint32_t length;
  uint64_t enqueued_ms;
  uint32_t attempt = 0;
  uint64_t expires_at = 0;
};

struct Receipt {
  uint64_t first;
  uint16_t count;
  std::array<uint8_t, 32> digest;
  uint64_t recorded_at = 0;
};

std::string RecordValue(Record type);
std::string EncodeEnqueue(const Request& request);
std::array<uint8_t, 32> Digest(std::string_view value);

// Only committed records advance the queue. Message bodies stay in the partition log.
class QueueState {
 public:
  explicit QueueState(QueuePolicy policy);

  std::string Initialization() const;
  // Historical snapshot replay can yield between whole batches. Live apply drains to hw.
  absl::Status Apply(const cluster::raft::PartitionLog& log, int64_t hw,
                     size_t replay_bytes = SIZE_MAX);
  int64_t ProtectedOffset() const;
  bool Recovered() const;
  // Planned records that are not yet applied are passed as pending counts.
  bool CanReserveReceipts(uint16_t messages, size_t pending_enqueues = 0,
                          uint64_t pending_messages = 0) const;
  std::optional<uint64_t> NextReceiptExpiry() const;
  void RebuildReceiptIndex();

  QueuePolicy policy;
  bool initialized = false;
  int64_t initialization_end = 0;
  int64_t applied = 0;
  int64_t trim_cut = 0;
  int64_t trim_end = 0;
  int64_t recovery_cut = 0;
  int64_t recovery_end = 0;
  uint64_t log_bytes = 0;
  uint64_t next_sequence = 1;
  uint64_t next_delivery = 1;
  std::map<uint64_t, Message> messages;
  std::set<uint64_t> ready;
  std::map<Id, uint64_t> leased;
  std::set<std::pair<uint64_t, Id>> expirations;
  std::map<Id, Receipt> enqueues;
  std::map<Id, uint64_t> acknowledged;
  std::optional<ReceiptPolicy> receipt_policy;
  uint64_t receipt_time = 0;

  // Latest committed lease clock, from Lease issue times and Expire records. A new term
  // resumes from it. Logs written before this clock used leader wall-clock milliseconds.
  uint64_t lease_time = 0;

 private:
  absl::Status ApplyRecord(std::string_view value, int64_t offset, uint64_t enqueued_ms,
                           const char* batch);
  bool ApplyEnqueue(std::string_view value, int64_t offset, uint64_t enqueued_ms, const char* batch,
                    Reader* reader);
  bool ApplyLease(Reader* reader);
  bool FinishLease(Record type, Reader* reader);
  void PruneReceipts();

  std::set<std::pair<uint64_t, Id>> enqueue_times_;
  std::set<std::pair<uint64_t, Id>> ack_times_;
};

}  // namespace dfly::stream
