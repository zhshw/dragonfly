// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/queue_snapshot.h"

#include <cstring>

#include "server/cluster/raft/log/record_batch.h"
#include "server/cluster/raft/quorum/membership_history.h"

namespace dfly::stream {
namespace {
using namespace std;
namespace raft = cluster::raft;

constexpr string_view kMagic = "DFQS\x01";
constexpr string_view kReceiptMagic = "DFQS\x02";
constexpr size_t kChunk = 256 << 10;

template <size_t N> string_view AsBytes(const array<uint8_t, N>& value) {
  return {reinterpret_cast<const char*>(value.data()), value.size()};
}

string Encode(const QueueState& image, int64_t resume_at, string_view cluster_id) {
  string bytes(image.receipt_policy ? kReceiptMagic : kMagic);
  PutString(cluster_id, &bytes);
  PutBlob(image.Initialization(), &bytes);
  Put<uint64_t>(image.applied, &bytes);
  Put<uint64_t>(resume_at, &bytes);
  Put<uint64_t>(image.trim_cut, &bytes);
  Put<uint64_t>(image.trim_end, &bytes);
  Put(image.next_sequence, &bytes);
  Put(image.next_delivery, &bytes);
  if (image.receipt_policy) {
    image.receipt_policy->Encode(&bytes);
    Put(image.receipt_time, &bytes);
  }
  Put<uint64_t>(image.messages.size(), &bytes);
  for (const auto& [sequence, message] : image.messages) {
    Put(sequence, &bytes);
    Put<uint64_t>(message.offset, &bytes);
    Put<uint32_t>(message.body_offset, &bytes);
    Put(message.length, &bytes);
    Put(message.enqueued_ms, &bytes);
    Put(message.attempt, &bytes);
    Put(message.expires_at, &bytes);
  }
  Put<uint64_t>(image.leased.size(), &bytes);
  for (const auto& [token, sequence] : image.leased) {
    PutId(token, &bytes);
    Put(sequence, &bytes);
  }
  Put<uint64_t>(image.enqueues.size(), &bytes);
  for (const auto& [id, receipt] : image.enqueues) {
    PutId(id, &bytes);
    Put(receipt.first, &bytes);
    Put(receipt.count, &bytes);
    bytes.append(AsBytes(receipt.digest));
    if (image.receipt_policy)
      Put(receipt.recorded_at, &bytes);
  }
  Put<uint64_t>(image.acknowledged.size(), &bytes);
  for (const auto& [token, recorded_at] : image.acknowledged) {
    PutId(token, &bytes);
    if (image.receipt_policy)
      Put(recorded_at, &bytes);
  }
  bytes.append(AsBytes(Digest(bytes)));
  return bytes;
}

bool ReadMessages(Reader* reader, QueueState* state) {
  uint64_t count, last_offset = 0;
  if (!reader->Number(&count))
    return false;
  for (uint64_t i = 0; i < count; ++i) {
    uint64_t sequence, offset;
    uint32_t body_offset;
    Message message{};
    if (!reader->Number(&sequence) || !reader->Number(&offset) || !reader->Number(&body_offset) ||
        !reader->Number(&message.length) || !reader->Number(&message.enqueued_ms) ||
        !reader->Number(&message.attempt) || !reader->Number(&message.expires_at) ||
        sequence == 0 || sequence >= state->next_sequence ||
        (!state->messages.empty() && sequence <= state->messages.rbegin()->first) ||
        offset < last_offset || offset >= uint64_t(state->applied) || body_offset > kMaxFrame ||
        message.length > kMaxMessage || message.length > kMaxFrame - body_offset ||
        message.attempt > kMaxAttempts || (message.expires_at && message.attempt == 0)) {
      return false;
    }
    last_offset = offset;
    message.offset = offset;
    message.body_offset = body_offset;
    state->messages.emplace(sequence, message);
    state->ready.insert(sequence);
  }
  return true;
}

bool ReadTables(Reader* reader, QueueState* state) {
  uint64_t count;
  if (!reader->Number(&count) || count > state->policy.max_inflight)
    return false;
  for (uint64_t i = 0; i < count; ++i) {
    Id token;
    uint64_t sequence;
    if (!reader->Identifier(&token) || !reader->Number(&sequence) ||
        !state->ready.erase(sequence) || !state->leased.emplace(token, sequence).second)
      return false;
    auto expires = state->messages.at(sequence).expires_at;
    if (expires == 0)
      return false;
    state->expirations.emplace(expires, token);

    // The lease clock resumes no earlier than the latest issue time of an active lease.
    state->lease_time =
        max(state->lease_time, expires - min<uint64_t>(expires, state->policy.lease_ms));
  }
  for (uint64_t sequence : state->ready) {
    if (state->messages.at(sequence).expires_at != 0)
      return false;
  }
  if (!reader->Number(&count))
    return false;
  for (uint64_t i = 0; i < count; ++i) {
    Id id;
    Receipt receipt;
    string_view digest;
    if (!reader->Identifier(&id) || !reader->Number(&receipt.first) ||
        !reader->Number(&receipt.count) || !reader->Bytes(receipt.digest.size(), &digest) ||
        (state->receipt_policy &&
         (!reader->Number(&receipt.recorded_at) || receipt.recorded_at > state->receipt_time)) ||
        receipt.first == 0 || receipt.first >= state->next_sequence || receipt.count == 0 ||
        receipt.count > kMaxBatch || receipt.count > state->next_sequence - receipt.first)
      return false;
    memcpy(receipt.digest.data(), digest.data(), digest.size());
    if (!state->enqueues.emplace(id, receipt).second)
      return false;
  }
  if (!reader->Number(&count))
    return false;
  for (uint64_t i = 0; i < count; ++i) {
    Id token;
    uint64_t recorded_at = 0;
    if (!reader->Identifier(&token) || state->leased.contains(token) ||
        (state->receipt_policy &&
         (!reader->Number(&recorded_at) || recorded_at > state->receipt_time)) ||
        !state->acknowledged.emplace(token, recorded_at).second)
      return false;
  }
  return reader->remaining().empty();
}

absl::StatusOr<QueueState> Decode(string_view bytes, raft::LogPosition cut, QueuePolicy policy,
                                  string_view cluster_id) {
  const bool windowed = bytes.starts_with(kReceiptMagic);
  if ((!windowed && !bytes.starts_with(kMagic)) || bytes.size() <= kMagic.size() + 32)
    return absl::DataLossError("Invalid queue snapshot version");
  auto digest = bytes.substr(bytes.size() - 32);
  bytes.remove_suffix(digest.size());
  if (AsBytes(Digest(bytes)) != digest)
    return absl::DataLossError("Queue snapshot SHA256 mismatch");

  QueueState state(policy);
  Reader reader(bytes.substr(kMagic.size()));
  string_view cluster, init;
  uint64_t offset, resume, trim, trim_end;
  if (!reader.String(&cluster) || !reader.Blob(&init) || cluster != cluster_id ||
      init != state.Initialization())
    return absl::DataLossError("Queue snapshot identity or policy differs from the queue");
  if (!reader.Number(&offset) || !reader.Number(&resume) || !reader.Number(&trim) ||
      !reader.Number(&trim_end) || !reader.Number(&state.next_sequence) ||
      !reader.Number(&state.next_delivery) || state.next_sequence == 0 ||
      state.next_delivery == 0 || offset != uint64_t(cut.end_offset) || resume > INT64_MAX ||
      resume <= offset || trim >= offset || trim_end > offset || ((trim == 0) != (trim_end == 0)) ||
      (trim != 0 && trim_end <= trim))
    return absl::DataLossError("Invalid queue snapshot bounds");

  state.applied = state.recovery_cut = offset;
  state.recovery_end = resume;
  state.trim_cut = trim;
  state.trim_end = trim_end;
  state.initialized = true;
  if (windowed) {
    ReceiptPolicy receipts;
    if (!ReceiptPolicy::Decode(&reader, &receipts) || !receipts.FitsBudget(policy.max_log_bytes) ||
        !reader.Number(&state.receipt_time)) {
      return absl::DataLossError("Invalid queue receipt policy or clock in snapshot");
    }
    state.receipt_policy = receipts;
  }
  if (!ReadMessages(&reader, &state) || !ReadTables(&reader, &state) ||
      state.ProtectedOffset() < state.trim_cut)
    return absl::DataLossError("Invalid queue snapshot state");
  state.RebuildReceiptIndex();
  return state;
}

using ReadChunk = absl::FunctionRef<absl::StatusOr<raft::SnapshotChunk>(int64_t, size_t)>;

absl::StatusOr<QueueState> ReadSnapshot(raft::LogPosition cut, QueuePolicy policy,
                                        string_view cluster_id, ReadChunk read) {
  string bytes;
  int64_t pos = 0;
  while (true) {
    auto prefix = read(pos, 12);
    if (!prefix.ok())
      return prefix.status();
    auto length = raft::RecordBatchSize(prefix->bytes);
    if (!length.ok())
      return length.status();
    if (*length > uint64_t(prefix->total_size - pos) ||
        uint64_t(prefix->total_size) > policy.max_log_bytes) {
      return absl::DataLossError("Queue snapshot exceeds its file boundary or disk budget");
    }
    auto batch_bytes = read(pos, *length);
    if (!batch_bytes.ok())
      return batch_bytes.status();
    vector<raft::RecordView> records;
    auto batch = raft::DecodeRecordBatch(batch_bytes->bytes, &records);
    if (!batch.ok())
      return batch.status();
    if (!batch->control) {
      if (records.size() != 1 || records.front().key || !records.front().value ||
          records.front().value->empty() || records.front().value->size() > kChunk) {
        return absl::DataLossError("Invalid queue snapshot payload record");
      }
      bytes.append(*records.front().value);
    }
    pos += *length;
    if (pos == prefix->total_size)
      break;
  }
  return Decode(bytes, cut, policy, cluster_id);
}
}  // namespace

absl::StatusOr<QueueState> ReadQueueSnapshot(const raft::PartitionLog& log, raft::LogPosition cut,
                                             QueuePolicy policy, string_view cluster_id) {
  return ReadSnapshot(cut, policy, cluster_id,
                      [&](int64_t pos, size_t len) { return log.ReadSnapshot(cut, pos, len); });
}

absl::Status ValidateQueueSnapshot(const raft::SnapshotWriter& writer, QueuePolicy policy,
                                   string_view cluster_id) {
  return ReadSnapshot(writer.id(), policy, cluster_id,
                      [&](int64_t pos, size_t len) { return writer.Read(pos, len); })
      .status();
}

absl::Status WriteQueueSnapshot(const QueueState& image, int64_t resume_at, int64_t hw,
                                string_view cluster_id, const raft::MembershipHistory& membership,
                                raft::PartitionLog* log) {
  if (!image.initialized || image.applied <= log->StartOffset() || resume_at <= image.applied ||
      resume_at > hw)
    return absl::InvalidArgumentError("Invalid committed queue snapshot cut");

  auto last = log->Read(image.applied - 1, image.applied, 0);
  if (!last.ok())
    return last.status();
  auto info = raft::DecodeRecordBatch(*last);
  if (!info.ok())
    return info.status();
  auto cut = info->end;
  if (cut.end_offset != image.applied)
    return absl::DataLossError("Queue snapshot cut is not a batch boundary");
  auto now = info->timestamp_ms;
  auto header = membership.SnapshotHeader(cut, now, now);
  if (!header.ok())
    return header.status();
  auto header_info = raft::DecodeRecordBatch(*header);
  if (!header_info.ok())
    return header_info.status();

  string image_bytes = Encode(image, resume_at, cluster_id);
  string bytes = *std::move(header);
  int64_t offset = header_info->end.end_offset;
  for (string_view remaining(image_bytes); !remaining.empty();) {
    auto chunk = remaining.substr(0, kChunk);
    if (auto s = raft::AppendSingleRecordBatch(offset++, cut.epoch, now, array{chunk}, &bytes);
        !s.ok())
      return s;
    remaining.remove_prefix(chunk.size());
  }
  auto footer = raft::MakeSnapshotFooterBatch(offset, cut.epoch, now);
  if (!footer.ok())
    return footer.status();
  bytes.append(*footer);
  auto used = log->StorageBytes();
  if (!used.ok())
    return used.status();
  if (*used > image.policy.max_log_bytes || bytes.size() > image.policy.max_log_bytes - *used)
    return absl::ResourceExhaustedError("Insufficient disk budget for a temporary queue snapshot");
  auto writer = log->BeginSnapshot(cut, bytes.size());
  if (!writer.ok())
    return writer.status();
  if (auto s = (*writer)->Append(0, bytes); !s.ok())
    return s;
  return log->InstallSnapshot(writer->get(), hw, [&](const auto& source) {
    return ValidateQueueSnapshot(source, image.policy, cluster_id);
  });
}

}  // namespace dfly::stream
