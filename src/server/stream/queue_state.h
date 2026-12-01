// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/status/status.h>

#include <chrono>
#include <map>
#include <set>
#include <vector>

#include "server/stream/lease_credits.h"
#include "server/stream/slot_move.h"
#include "server/stream/subject_mapping.h"

namespace dfly::cluster::raft {
class PartitionLog;
}

namespace dfly::stream {

// Attempts of logs without a RetryPolicy record. Init records always carry this value.
inline constexpr uint32_t kMaxAttempts = 5;
// Admission reserves control records for every remaining attempt, so this bound stays small.
inline constexpr uint32_t kMaxRetryAttempts = 100;
inline constexpr size_t kMaxBackoffSteps = 16;
inline constexpr uint32_t kMaxRetryDelayMs = 3600000;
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
  kPruneReceipts,
  kNack,
  kTouch,
  kRetryPolicy,
  kPruneFailed,
  kRoutedEnqueue,
  kPartitionLayout,
  kLeaseCredits,
  kSlotMove,
  kAssignedEnqueue,
  kPruneMovedReceipts
};

enum class NackKind : uint8_t { kBackoff = 0, kDelay = 1, kTerminate = 2 };
enum class FailReason : uint8_t { kNack = 1, kExpired = 2, kTerminated = 3 };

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

// Redelivery limit, delays and Failed retention. Without a record the queue uses the
// original behavior: five attempts, immediate redelivery and no retained Failed messages.
struct RetryPolicy {
  uint32_t max_attempts = kMaxAttempts;
  std::vector<uint32_t> backoff_ms;
  uint32_t failed_ms = 0;
  uint32_t max_failed = 0;

  bool Valid() const;
  bool Retains() const {
    return max_failed != 0;
  }
  uint32_t Backoff(uint32_t attempt) const;
  uint64_t SnapshotBudget() const;
  void Encode(std::string* output) const;
  static bool Decode(Reader* input, RetryPolicy* policy);
  bool operator==(const RetryPolicy&) const = default;
};

// Both tables must fit twice, for the published and the temporary snapshot.
bool FitsSnapshotBudget(const std::optional<ReceiptPolicy>& receipts, const RetryPolicy& retry,
                        uint64_t disk_bytes);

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
  uint16_t slot = kSlotCount;

  // In a routed enqueue the subject immediately precedes the body in the same log record.
  uint16_t subject_length = 0;
  uint64_t enqueued_ms;
  uint32_t attempt = 0;
  uint32_t bucket = kUnmappedBucket;
  uint64_t expires_at = 0;

  // Lease clock time before which a returned message is not delivered again. 0 when ready.
  uint64_t available_at = 0;
};

struct FailedMessage {
  uint64_t sequence;
  Message message;
  FailReason reason;
  uint64_t failed_at;
};

struct Receipt {
  uint64_t first;
  uint16_t count;
  std::array<uint8_t, 32> digest;
  uint16_t slot = kSlotCount;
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
  void RebuildFailedIndex();
  std::optional<uint64_t> NextFailedExpiry() const;
  uint64_t ReadyCount() const {
    return ready.size() + delayed.size();
  }
  // Position of the oldest retained Failed message, or the next position when none is left.
  uint64_t FailedStart() const {
    return failed.empty() ? next_failed : failed.begin()->first;
  }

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

  // Returned messages waiting for their redelivery time, as (available_at, sequence).
  std::set<std::pair<uint64_t, uint64_t>> delayed;
  std::map<Id, uint64_t> leased;
  std::set<std::pair<uint64_t, Id>> expirations;
  std::map<Id, Receipt> enqueues;
  std::map<Id, uint64_t> acknowledged;
  std::optional<ReceiptPolicy> receipt_policy;
  uint64_t receipt_time = 0;

  // Latest committed lease clock, from Lease issue times and Expire records. A new term
  // resumes from it. Logs written before this clock used leader wall-clock milliseconds.
  uint64_t lease_time = 0;

  RetryPolicy retry;

  // Set once a RetryPolicy record applies. Snapshots then use the format that carries it.
  bool retry_configured = false;
  bool routed_records = false;
  std::optional<PartitionLayout> layout;
  bool BindLayout(PartitionLayout assignment);
  std::optional<SubjectMapping> bucket_mapping;
  LeaseCredits credits;
  SlotMoves moves;
  uint64_t legacy_end = 0;
  bool Legacy(uint16_t slot, uint64_t sequence) const {
    return slot == kSlotCount && sequence < legacy_end;
  }
  bool PinsSlot(const Message& m, uint64_t sequence, uint16_t slot) const {
    return m.slot == slot || Legacy(m.slot, sequence);
  }
  uint32_t LeaseLimit() const {
    return layout ? credits.allowance : policy.max_inflight;
  }

  // Retained Failed messages by failure position. Positions start at 1 and never repeat.
  std::map<uint64_t, FailedMessage> failed;
  uint64_t next_failed = 1;

 private:
  absl::Status ApplyRecord(std::string_view value, int64_t offset, uint64_t enqueued_ms,
                           const char* batch);
  bool ApplyEnqueue(bool routed, std::string_view value, int64_t offset, uint64_t enqueued_ms,
                    const char* batch, Reader* reader);
  bool ApplyLease(Reader* reader);
  bool FinishLease(Record type, Reader* reader);
  bool ApplyNack(Reader* reader);
  bool ApplyTouch(Reader* reader);
  void Return(std::map<uint64_t, Message>::iterator message, uint64_t now, FailReason limit,
              NackKind kind = NackKind::kBackoff, uint32_t delay_ms = 0);
  void TrimFailed(size_t limit);
  void PruneReceipts();

  std::set<std::pair<uint64_t, Id>> enqueue_times_;
  std::set<std::pair<uint64_t, Id>> ack_times_;
  std::multiset<int64_t> failed_offsets_;
};

}  // namespace dfly::stream
