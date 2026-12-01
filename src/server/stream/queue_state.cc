// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/queue_state.h"

#include <openssl/sha.h>

#include <algorithm>
#include <limits>

#include "server/cluster/raft/log/partition_log.h"

namespace dfly::stream {
using namespace std;
namespace raft = cluster::raft;
namespace {
constexpr uint8_t kRecordVersion = 1;
}

bool ReceiptPolicy::Valid() const {
  return enqueue_ms && ack_ms && max_enqueue && max_ack;
}

bool ReceiptPolicy::FitsBudget(uint64_t disk_bytes) const {
  return Valid() && FitsSnapshotBudget(*this, RetryPolicy{}, disk_bytes);
}

uint64_t ReceiptPolicy::SnapshotBudget() const {
  // Covers one encoded ID and its receipt or a reserved message and lease, plus framing.
  return (uint64_t(max_enqueue) + max_ack) * 72 + 4096;
}

void ReceiptPolicy::Encode(string* output) const {
  Put(enqueue_ms, output);
  Put(ack_ms, output);
  Put(max_enqueue, output);
  Put(max_ack, output);
}

bool ReceiptPolicy::Decode(Reader* input, ReceiptPolicy* policy) {
  return input->Number(&policy->enqueue_ms) && input->Number(&policy->ack_ms) &&
         input->Number(&policy->max_enqueue) && input->Number(&policy->max_ack) && policy->Valid();
}

bool RetryPolicy::Valid() const {
  return max_attempts >= 1 && max_attempts <= kMaxRetryAttempts &&
         backoff_ms.size() <= kMaxBackoffSteps &&
         ranges::all_of(backoff_ms, [](uint32_t ms) { return ms <= kMaxRetryDelayMs; }) &&
         (failed_ms == 0) == (max_failed == 0);
}

uint32_t RetryPolicy::Backoff(uint32_t attempt) const {
  if (backoff_ms.empty())
    return 0;
  return backoff_ms[min<size_t>(max<uint32_t>(attempt, 1) - 1, backoff_ms.size() - 1)];
}

uint64_t RetryPolicy::SnapshotBudget() const {
  // Covers one encoded Failed entry per retained message, plus the policy itself.
  return uint64_t(max_failed) * 80 + 4 * kMaxBackoffSteps + 64;
}

void RetryPolicy::Encode(string* output) const {
  Put(max_attempts, output);
  Put<uint8_t>(backoff_ms.size(), output);
  for (uint32_t ms : backoff_ms)
    Put(ms, output);
  Put(failed_ms, output);
  Put(max_failed, output);
}

bool RetryPolicy::Decode(Reader* input, RetryPolicy* policy) {
  uint8_t steps;
  if (!input->Number(&policy->max_attempts) || !input->Number(&steps) || steps > kMaxBackoffSteps)
    return false;
  policy->backoff_ms.resize(steps);
  for (auto& ms : policy->backoff_ms) {
    if (!input->Number(&ms))
      return false;
  }
  return input->Number(&policy->failed_ms) && input->Number(&policy->max_failed) && policy->Valid();
}

bool FitsSnapshotBudget(const optional<ReceiptPolicy>& receipts, const RetryPolicy& retry,
                        uint64_t disk_bytes) {
  if ((receipts && !receipts->Valid()) || !retry.Valid())
    return false;
  const uint64_t tables = (receipts ? receipts->SnapshotBudget() : 0) + retry.SnapshotBudget();
  return 2 * tables + kLogHeadroom < disk_bytes;
}

uint64_t ReceiptClock::Observe(int32_t epoch, uint64_t committed, TimePoint now) {
  if (epoch != epoch_) {
    epoch_ = epoch;
    base_ = committed;
    start_ = now;
  }
  auto elapsed = chrono::duration_cast<chrono::milliseconds>(now - start_).count();
  return max(committed, base_ + min<uint64_t>(max<int64_t>(0, elapsed), UINT64_MAX - base_));
}

string RecordValue(Record type) {
  string value;
  Put(kRecordVersion, &value);
  Put(static_cast<uint8_t>(type), &value);
  return value;
}

string EncodeEnqueue(const Request& request) {
  const bool routed = request.slot < kSlotCount;
  auto value = RecordValue(routed ? Record::kRoutedEnqueue : Record::kEnqueue);
  if (routed)
    Put(request.slot, &value);
  PutId(request.request_id, &value);
  Put<uint16_t>(request.messages.size(), &value);
  for (const auto& body : request.messages) {
    if (routed) {
      Put<uint16_t>(request.subject.size(), &value);
      Put<uint32_t>(body.size(), &value);
      value.append(request.subject);
      value.append(body);
    } else {
      PutBlob(body, &value);
    }
  }
  return value;
}

array<uint8_t, 32> Digest(string_view value) {
  array<uint8_t, 32> digest;
  SHA256(reinterpret_cast<const uint8_t*>(value.data()), value.size(), digest.data());
  return digest;
}

QueueState::QueueState(QueuePolicy config) : policy(config) {
}

string QueueState::Initialization() const {
  auto value = RecordValue(Record::kInit);
  PutId(policy.resource.queue, &value);
  Put(policy.resource.partition, &value);
  Put(policy.lease_ms, &value);
  Put(policy.max_inflight, &value);
  Put(policy.max_log_bytes, &value);
  Put(kMaxAttempts, &value);
  return value;
}

int64_t QueueState::ProtectedOffset() const {
  // Assignments of sequence and offset both follow the append order. Retained Failed
  // bodies also pin their batches.
  int64_t offset = messages.empty() ? applied : messages.begin()->second.offset;
  return failed_offsets_.empty() ? offset : min(offset, *failed_offsets_.begin());
}

void QueueState::RebuildFailedIndex() {
  failed_offsets_.clear();
  for (const auto& [position, entry] : failed)
    failed_offsets_.insert(entry.message.offset);
}

optional<uint64_t> QueueState::NextFailedExpiry() const {
  if (failed.empty() || !retry.failed_ms)
    return nullopt;
  const uint64_t start = failed.begin()->second.failed_at;
  return start + min<uint64_t>(retry.failed_ms, UINT64_MAX - start);
}

void QueueState::TrimFailed(size_t limit) {
  while (failed.size() > limit) {
    failed_offsets_.erase(failed_offsets_.find(failed.begin()->second.message.offset));
    failed.erase(failed.begin());
  }
}

void QueueState::Return(map<uint64_t, Message>::iterator it, uint64_t now, FailReason limit,
                        NackKind kind, uint32_t delay_ms) {
  auto& message = it->second;
  message.expires_at = 0;
  const bool exhausted = kind == NackKind::kTerminate || message.attempt >= retry.max_attempts;
  if (!exhausted) {
    const uint64_t delay = kind == NackKind::kDelay ? delay_ms : retry.Backoff(message.attempt);
    if (delay == 0) {
      ready.insert(it->first);
    } else {
      message.available_at = now + min<uint64_t>(delay, UINT64_MAX - now);
      delayed.emplace(message.available_at, it->first);
    }
    return;
  }
  if (retry.Retains()) {
    const auto reason = kind == NackKind::kTerminate ? FailReason::kTerminated : limit;
    failed.emplace(next_failed++, FailedMessage{it->first, message, reason, now});
    failed_offsets_.insert(message.offset);
    TrimFailed(retry.max_failed);
  }
  messages.erase(it);
}

bool QueueState::Recovered() const {
  return initialized && applied >= recovery_end;
}

bool QueueState::BindLayout(PartitionLayout assignment) {
  if (assignment.bucket_consumers) {
    auto mapping = SubjectMapping::Parse(assignment.mapping);
    if (!mapping.ok())
      return false;
    bucket_mapping = *std::move(mapping);
  }
  layout = std::move(assignment);
  return true;
}

bool QueueState::CanReserveReceipts(uint16_t count, size_t pending_enqueues,
                                    uint64_t pending_messages) const {
  // An ACK moves one message into the ACK receipts, so it does not change this sum.
  return !receipt_policy ||
         (enqueues.size() + moves.receipt_count + pending_enqueues < receipt_policy->max_enqueue &&
          acknowledged.size() + messages.size() + pending_messages + count <=
              receipt_policy->max_ack);
}

optional<uint64_t> QueueState::NextReceiptExpiry() const {
  if (!receipt_policy)
    return nullopt;
  auto deadline = [](const auto& times, uint32_t window) -> optional<uint64_t> {
    if (times.empty())
      return nullopt;
    const uint64_t start = times.begin()->first;
    return start + min<uint64_t>(window, UINT64_MAX - start);
  };
  auto enqueue = deadline(enqueue_times_, receipt_policy->enqueue_ms);
  if (!moves.exported_expiries.empty()) {
    const auto next = *moves.exported_expiries.begin();
    enqueue = min(enqueue.value_or(next), next);
  }
  auto ack = deadline(ack_times_, receipt_policy->ack_ms);
  return enqueue && ack ? min(*enqueue, *ack) : (enqueue ? enqueue : ack);
}

void QueueState::RebuildReceiptIndex() {
  enqueue_times_.clear();
  ack_times_.clear();
  if (receipt_policy) {
    for (const auto& [id, receipt] : enqueues)
      enqueue_times_.emplace(receipt.recorded_at, id);
    for (const auto& [token, recorded_at] : acknowledged)
      ack_times_.emplace(recorded_at, token);
  }
}

void QueueState::PruneReceipts() {
  auto prune = [this](auto& times, auto& receipts, uint32_t window) {
    while (!times.empty() && receipt_time - times.begin()->first >= window) {
      receipts.erase(times.begin()->second);
      times.erase(times.begin());
    }
  };
  prune(enqueue_times_, enqueues, receipt_policy->enqueue_ms);
  prune(ack_times_, acknowledged, receipt_policy->ack_ms);
}

absl::Status QueueState::Apply(const raft::PartitionLog& log, int64_t hw, size_t replay_bytes) {
  if (applied < log.StartOffset() || hw < applied)
    return absl::DataLossError("Invalid queue replay bounds");
  const int64_t end = min(hw, log.End().end_offset);
  while (applied < end) {
    auto bytes = log.Read(applied, end, 0);
    if (!bytes.ok())
      return bytes.status();
    vector<raft::RecordView> records;
    auto batch = raft::DecodeRecordBatch(*bytes, &records);
    if (!batch.ok())
      return batch.status();
    if (batch->base_offset != applied || batch->end.end_offset > end)
      return absl::DataLossError("Queue replay did not find the expected batch");
    if (!batch->control) {
      for (const auto& record : records) {
        if (!record.value)
          return absl::DataLossError("Queue record missing its value");
        if (auto status =
                ApplyRecord(*record.value, record.offset, batch->timestamp_ms, bytes->data());
            !status.ok())
          return status;
      }
    }
    applied = batch->end.end_offset;
    if (applied == recovery_end && (trim_end != recovery_end || trim_cut != recovery_cut))
      return absl::DataLossError("Queue snapshot recovery boundary did not match TrimPrefix");
    if (batch->base_offset < recovery_end && applied > recovery_end)
      return absl::DataLossError("Queue snapshot recovery boundary is not a batch boundary");
    log_bytes += bytes->size();
    if (bytes->size() >= replay_bytes)
      break;
    replay_bytes -= bytes->size();
  }
  return absl::OkStatus();
}

absl::Status QueueState::ApplyRecord(string_view value, int64_t offset, uint64_t enqueued_ms,
                                     const char* batch) {
  Reader input(value);
  uint8_t version, kind;
  if (!input.Number(&version) || version != kRecordVersion || !input.Number(&kind))
    return absl::DataLossError("Unsupported queue record version");
  auto type = static_cast<Record>(kind);
  if (type == Record::kInit) {
    if (initialized || value != Initialization())
      return absl::FailedPreconditionError("Queue identity or policy differs from the log");
    initialized = true;
    initialization_end = offset + 1;
    return absl::OkStatus();
  }
  if (!initialized)
    return absl::DataLossError("Queue data without initialization");
  if (receipt_policy && (type == Record::kEnqueue || type == Record::kAssignedEnqueue ||
                         type == Record::kRoutedEnqueue || type == Record::kAck)) {
    if (value.size() < 2 + sizeof(uint64_t))
      return absl::DataLossError("Missing queue receipt time");
    Reader clock(value.substr(value.size() - sizeof(uint64_t)));
    uint64_t time;
    if (!clock.Number(&time) || time < receipt_time)
      return absl::DataLossError("Regressing queue receipt time");
    receipt_time = time;
    // Hash the original operation, excluding the replicated clock suffix.
    value.remove_suffix(sizeof(uint64_t));
    input = Reader(value.substr(2));
  }
  bool valid = false;
  switch (type) {
    case Record::kPruneMovedReceipts: {
      uint32_t origin;
      uint64_t clock;
      valid = layout && input.Number(&origin) && input.Number(&clock);
      if (valid) {
        for (auto& [slot, table] : moves.receipts)
          erase_if(table, [&](const auto& item) {
            const auto& r = item.second;
            return r.origin == origin && r.expiry && r.expiry <= clock;
          });
        moves.RebuildExpiry();
      }
      break;
    }
    case Record::kAssignedEnqueue: {
      uint64_t generation;
      if (!layout || !input.Number(&generation))
        break;
      value = input.remaining();
      uint16_t slot;
      uint8_t nested_version, nested_kind;
      Reader check(value);
      if (!check.Number(&nested_version) || nested_version != kRecordVersion ||
          !check.Number(&nested_kind) ||
          nested_kind != static_cast<uint8_t>(Record::kRoutedEnqueue) || !check.Number(&slot) ||
          slot >= kSlotCount || moves.LocalOwner(*layout, slot).generation != generation)
        break;
      input = Reader(value.substr(2));
      valid = ApplyEnqueue(true, value, offset, enqueued_ms, batch, &input);
      break;
    }
    case Record::kEnqueue:
    case Record::kRoutedEnqueue:
      valid =
          ApplyEnqueue(type == Record::kRoutedEnqueue, value, offset, enqueued_ms, batch, &input);
      break;
    case Record::kPartitionLayout: {
      auto assignment = PartitionLayout::Decode(&input);
      valid = !layout && assignment && policy.resource.partition >= assignment->first;
      if (valid) {
        valid = assignment->max_inflight == policy.max_inflight &&
                leased.size() <= assignment->InitialCredits(policy.resource.partition);
        if (valid) {
          credits.allowance = assignment->InitialCredits(policy.resource.partition);
          if (assignment->count == 1 && assignment->first == policy.resource.partition)
            legacy_end = next_sequence;
          valid = BindLayout(*std::move(assignment));
        }
      }
      break;
    }
    case Record::kSlotMove: {
      uint8_t phase;
      if (!input.Number(&phase))
        break;
      auto move = SlotMove::Decode(&input);
      valid = layout && move && moves.Apply(static_cast<MovePhase>(phase), *move, &input, this);
      if (valid)
        moves.revision = offset + 1;
      break;
    }
    case Record::kLeaseCredits: {
      auto transfer = CreditTransfer::Decode(&input);
      valid =
          transfer && layout &&
          credits.Apply(*transfer, *layout, policy.resource.partition, leased.size(), offset + 1);
      break;
    }
    case Record::kLease:
      valid = ApplyLease(&input);
      break;
    case Record::kAck:
    case Record::kExpire:
      valid = FinishLease(type, &input);
      break;
    case Record::kNack:
      valid = ApplyNack(&input);
      break;
    case Record::kTouch:
      valid = ApplyTouch(&input);
      break;
    case Record::kRetryPolicy: {
      RetryPolicy configured;
      valid = !retry_configured && RetryPolicy::Decode(&input, &configured) &&
              FitsSnapshotBudget(receipt_policy, configured, policy.max_log_bytes);
      if (valid) {
        retry = std::move(configured);
        retry_configured = true;
        TrimFailed(retry.max_failed);
      }
      break;
    }
    case Record::kPruneFailed: {
      uint64_t time;
      valid = input.Number(&time);
      if (valid) {
        lease_time = max(lease_time, time);
        while (retry.failed_ms && !failed.empty() &&
               time - min(time, failed.begin()->second.failed_at) >= retry.failed_ms)
          TrimFailed(failed.size() - 1);
      }
      break;
    }
    case Record::kTrimPrefix: {
      uint64_t cut;
      valid = input.Number(&cut) && cut > uint64_t(trim_cut) && cut <= uint64_t(offset) &&
              cut <= uint64_t(ProtectedOffset());
      if (valid) {
        trim_cut = cut;
        trim_end = offset + 1;
      }
      break;
    }
    case Record::kReceiptPolicy: {
      ReceiptPolicy configured;
      valid = !receipt_policy && ReceiptPolicy::Decode(&input, &configured) &&
              FitsSnapshotBudget(configured, retry, policy.max_log_bytes);
      if (valid) {
        receipt_policy = configured;
        RebuildReceiptIndex();
      }
      break;
    }
    case Record::kPruneReceipts: {
      uint64_t time;
      valid = receipt_policy && input.Number(&time) && time >= receipt_time;
      if (valid) {
        receipt_time = time;
        moves.exported_expiries.erase(moves.exported_expiries.begin(),
                                      moves.exported_expiries.upper_bound(time));
        PruneReceipts();
      }
      break;
    }
    case Record::kInit:
      break;
  }
  return valid && input.remaining().empty() ? absl::OkStatus()
                                            : absl::DataLossError("Invalid queue state transition");
}

bool QueueState::ApplyEnqueue(bool routed, string_view value, int64_t offset, uint64_t enqueued_ms,
                              const char* batch, Reader* input) {
  Id id;
  uint16_t count;
  uint16_t slot = kSlotCount;
  if (routed && (!input->Number(&slot) || slot >= kSlotCount))
    return false;
  if (routed && layout &&
      (moves.LocalOwner(*layout, slot).partition != policy.resource.partition ||
       moves.Frozen(slot)))
    return false;
  if (!input->Identifier(&id) || !input->Number(&count) || count == 0 || count > kMaxBatch ||
      count > numeric_limits<uint64_t>::max() - next_sequence || enqueues.contains(id) ||
      !CanReserveReceipts(count)) {
    return false;
  }
  routed_records |= routed;
  enqueues.emplace(id, Receipt{next_sequence, count, Digest(value), slot, receipt_time});
  if (receipt_policy)
    enqueue_times_.emplace(receipt_time, id);
  for (uint16_t i = 0; i < count; ++i) {
    string_view subject, body;
    uint16_t subject_length = 0;
    if (routed) {
      uint32_t body_length;
      if (!input->Number(&subject_length) || subject_length > kMaxSubject ||
          !input->Number(&body_length) || body_length > kMaxMessage ||
          !input->Bytes(subject_length, &subject) || !input->Bytes(body_length, &body))
        return false;
    } else if (!input->Blob(&body) || body.size() > kMaxMessage) {
      return false;
    }
    Message message{.offset = offset,
                    .body_offset = size_t(body.data() - batch),
                    .length = uint32_t(body.size()),
                    .slot = slot,
                    .subject_length = subject_length,
                    .enqueued_ms = enqueued_ms};
    if (bucket_mapping && !subject.empty() && subject != "work.tasks")
      message.bucket = bucket_mapping->MappedBucket(subject).value_or(kUnmappedBucket);
    messages.emplace(next_sequence, message);
    ready.insert(next_sequence++);
  }
  return true;
}

bool QueueState::ApplyLease(Reader* input) {
  uint64_t expires_at;
  uint16_t count;
  if (!input->Number(&expires_at) || expires_at == 0 || !input->Number(&count) || count == 0 ||
      count > kMaxBatch || leased.size() + count > LeaseLimit() ||
      count > numeric_limits<uint64_t>::max() - next_delivery) {
    return false;
  }
  // The lease was issued at this lease clock time. Delayed messages due by then qualify.
  const uint64_t issued = expires_at - min<uint64_t>(expires_at, policy.lease_ms);
  for (uint16_t i = 0; i < count; ++i) {
    uint64_t sequence;
    Id token;
    if (!input->Number(&sequence) || !input->Identifier(&token) || acknowledged.contains(token))
      return false;
    auto message_it = messages.find(sequence);
    if (message_it == messages.end())
      return false;
    auto& message = message_it->second;
    if (moves.Fenced(message.slot))
      return false;
    if (!ready.erase(sequence) && (!message.available_at || message.available_at > issued ||
                                   !delayed.erase({message.available_at, sequence}))) {
      return false;
    }
    if (!leased.emplace(token, sequence).second)
      return false;
    message.available_at = 0;
    ++message.attempt;
    message.expires_at = expires_at;
    lease_time = max(lease_time, issued);
    expirations.emplace(expires_at, token);
    ++next_delivery;
  }
  return true;
}

bool QueueState::FinishLease(Record type, Reader* input) {
  uint64_t now_ms = 0;
  uint16_t count;
  if ((type == Record::kExpire && !input->Number(&now_ms)) || !input->Number(&count) ||
      count == 0 || count > kMaxBatch) {
    return false;
  }
  lease_time = max(lease_time, now_ms);
  for (uint16_t i = 0; i < count; ++i) {
    Id token;
    if (!input->Identifier(&token))
      return false;
    auto lease = leased.find(token);
    if (lease == leased.end())
      return false;
    auto message = messages.find(lease->second);
    if (type == Record::kExpire && message->second.expires_at > now_ms)
      return false;
    expirations.erase({message->second.expires_at, token});
    leased.erase(lease);
    if (type == Record::kAck) {
      acknowledged.emplace(token, receipt_time);
      if (receipt_policy)
        ack_times_.emplace(receipt_time, token);
      messages.erase(message);
    } else {
      Return(message, now_ms, FailReason::kExpired);
    }
  }
  return true;
}

bool QueueState::ApplyNack(Reader* input) {
  uint64_t now_ms;
  uint8_t kind;
  uint32_t delay_ms;
  uint16_t count;
  if (!input->Number(&now_ms) || !input->Number(&kind) ||
      kind > static_cast<uint8_t>(NackKind::kTerminate) || !input->Number(&delay_ms) ||
      delay_ms > kMaxRetryDelayMs ||
      (static_cast<NackKind>(kind) != NackKind::kDelay && delay_ms != 0) ||
      !input->Number(&count) || count == 0 || count > kMaxBatch) {
    return false;
  }
  lease_time = max(lease_time, now_ms);
  for (uint16_t i = 0; i < count; ++i) {
    Id token;
    if (!input->Identifier(&token))
      return false;
    auto lease = leased.find(token);
    if (lease == leased.end())
      return false;
    auto message = messages.find(lease->second);
    expirations.erase({message->second.expires_at, token});
    leased.erase(lease);
    Return(message, now_ms, FailReason::kNack, static_cast<NackKind>(kind), delay_ms);
  }
  return true;
}

bool QueueState::ApplyTouch(Reader* input) {
  uint64_t expires_at;
  uint16_t count;
  if (!input->Number(&expires_at) || expires_at == 0 || !input->Number(&count) || count == 0 ||
      count > kMaxBatch) {
    return false;
  }
  lease_time = max(lease_time, expires_at - min<uint64_t>(expires_at, policy.lease_ms));
  for (uint16_t i = 0; i < count; ++i) {
    Id token;
    if (!input->Identifier(&token))
      return false;
    auto lease = leased.find(token);
    if (lease == leased.end())
      return false;

    // Progress extends the current attempt. A deadline never moves backwards.
    auto& message = messages.at(lease->second);
    expirations.erase({message.expires_at, token});
    message.expires_at = max(message.expires_at, expires_at);
    expirations.emplace(message.expires_at, token);
  }
  return true;
}

}  // namespace dfly::stream
