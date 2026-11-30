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
      count > numeric_limits<uint64_t>::max() - next_sequence || enqueues.contains(id)) {
    return false;
  }
  enqueues.emplace(id, Receipt{next_sequence, count, Digest(value)});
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
    if (type == Record::kAck)
      acknowledged.insert(token);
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
