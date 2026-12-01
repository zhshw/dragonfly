// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/queue_state.h"

#include <openssl/sha.h>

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
  return Valid() && 2 * SnapshotBudget() + kLogHeadroom < disk_bytes;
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
  auto value = RecordValue(Record::kEnqueue);
  PutId(request.request_id, &value);
  Put<uint16_t>(request.messages.size(), &value);
  for (const auto& body : request.messages)
    PutBlob(body, &value);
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
  // Assignments of sequence and offset both follow the append order.
  return messages.empty() ? applied : messages.begin()->second.offset;
}

bool QueueState::Recovered() const {
  return initialized && applied >= recovery_end;
}

bool QueueState::CanReserveReceipts(uint16_t count, size_t pending_enqueues,
                                    uint64_t pending_messages) const {
  // An ACK moves one message into the ACK receipts, so it does not change this sum.
  return !receipt_policy || (enqueues.size() + pending_enqueues < receipt_policy->max_enqueue &&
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
  if (receipt_policy && (type == Record::kEnqueue || type == Record::kAck)) {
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
    case Record::kEnqueue:
      valid = ApplyEnqueue(value, offset, enqueued_ms, batch, &input);
      break;
    case Record::kLease:
      valid = ApplyLease(&input);
      break;
    case Record::kAck:
    case Record::kExpire:
      valid = FinishLease(type, &input);
      break;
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
              configured.FitsBudget(policy.max_log_bytes);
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

bool QueueState::ApplyEnqueue(string_view value, int64_t offset, uint64_t enqueued_ms,
                              const char* batch, Reader* input) {
  Id id;
  uint16_t count;
  if (!input->Identifier(&id) || !input->Number(&count) || count == 0 || count > kMaxBatch ||
      count > numeric_limits<uint64_t>::max() - next_sequence || enqueues.contains(id) ||
      !CanReserveReceipts(count)) {
    return false;
  }
  enqueues.emplace(id, Receipt{next_sequence, count, Digest(value), receipt_time});
  if (receipt_policy)
    enqueue_times_.emplace(receipt_time, id);
  for (uint16_t i = 0; i < count; ++i) {
    string_view body;
    if (!input->Blob(&body) || body.size() > kMaxMessage)
      return false;
    messages.emplace(next_sequence, Message{offset, size_t(body.data() - batch),
                                            uint32_t(body.size()), enqueued_ms});
    ready.insert(next_sequence++);
  }
  return true;
}

bool QueueState::ApplyLease(Reader* input) {
  uint64_t expires_at;
  uint16_t count;
  if (!input->Number(&expires_at) || expires_at == 0 || !input->Number(&count) || count == 0 ||
      count > kMaxBatch || leased.size() + count > policy.max_inflight ||
      count > numeric_limits<uint64_t>::max() - next_delivery) {
    return false;
  }
  for (uint16_t i = 0; i < count; ++i) {
    uint64_t sequence;
    Id token;
    if (!input->Number(&sequence) || !input->Identifier(&token) || !ready.erase(sequence) ||
        acknowledged.contains(token) || !leased.emplace(token, sequence).second) {
      return false;
    }
    auto& message = messages.at(sequence);
    ++message.attempt;
    message.expires_at = expires_at;
    lease_time = max(lease_time, expires_at - min<uint64_t>(expires_at, policy.lease_ms));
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
    uint64_t sequence = lease->second;
    auto& message = messages.at(sequence);
    if (type == Record::kExpire && message.expires_at > now_ms)
      return false;
    expirations.erase({message.expires_at, token});
    leased.erase(lease);
    if (type == Record::kAck) {
      acknowledged.emplace(token, receipt_time);
      if (receipt_policy)
        ack_times_.emplace(receipt_time, token);
    }
    if (type == Record::kAck || message.attempt >= kMaxAttempts) {
      messages.erase(sequence);
    } else {
      message.expires_at = 0;
      ready.insert(sequence);
    }
  }
  return true;
}

}  // namespace dfly::stream
