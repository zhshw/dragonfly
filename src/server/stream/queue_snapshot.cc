// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/queue_snapshot.h"

#include <chrono>
#include <cstring>

#include "base/logging.h"
#include "server/cluster/raft/log/record_batch.h"
#include "server/cluster/raft/quorum/membership_history.h"

namespace dfly::stream {
namespace {
using namespace std;
namespace raft = cluster::raft;

constexpr string_view kMagic = "DFQS\x01";
constexpr string_view kReceiptMagic = "DFQS\x02";

// Adds the retry policy, lease clock, redelivery times and retained Failed messages.
constexpr string_view kRetryMagic = "DFQS\x03";

constexpr string_view kRoutedMagic = "DFQS\x04";
constexpr string_view kMoveMagic = "DFQS\x06";
constexpr string_view kLayoutMagic = "DFQS\x05";

bool UsesRetryFormat(const QueueState& image) {
  return image.retry_configured || !image.delayed.empty() || !image.failed.empty() ||
         image.next_failed != 1;
}

void PutMessage(uint64_t sequence, const Message& message, bool retry, bool routed, bool buckets,
                string* bytes) {
  Put(sequence, bytes);
  Put<uint64_t>(message.offset, bytes);
  Put<uint32_t>(message.body_offset, bytes);
  Put(message.length, bytes);
  Put(message.enqueued_ms, bytes);
  Put(message.attempt, bytes);
  Put(message.expires_at, bytes);
  if (retry)
    Put(message.available_at, bytes);
  if (routed) {
    Put(message.slot, bytes);
    Put(message.subject_length, bytes);
    if (buckets)
      Put(message.bucket, bytes);
  }
}

bool ReadMessage(Reader* reader, bool retry, const QueueState& state, uint64_t* sequence,
                 Message* message) {
  uint64_t offset;
  uint32_t body_offset;
  if (!reader->Number(sequence) || !reader->Number(&offset) || !reader->Number(&body_offset) ||
      !reader->Number(&message->length) || !reader->Number(&message->enqueued_ms) ||
      !reader->Number(&message->attempt) || !reader->Number(&message->expires_at) ||
      (retry && !reader->Number(&message->available_at)) || *sequence == 0 ||
      *sequence >= state.next_sequence || offset >= uint64_t(state.applied) ||
      body_offset > kMaxFrame || message->length > kMaxMessage ||
      message->length > kMaxFrame - body_offset || message->attempt > kMaxRetryAttempts ||
      (message->expires_at && message->attempt == 0) ||
      (message->expires_at && message->available_at)) {
    return false;
  }
  if (state.routed_records &&
      (!reader->Number(&message->slot) || message->slot > kSlotCount ||
       !reader->Number(&message->subject_length) || message->subject_length > kMaxSubject ||
       message->subject_length > body_offset ||
       (message->slot == kSlotCount && message->subject_length != 0)))
    return false;
  if (state.bucket_mapping &&
      (!reader->Number(&message->bucket) ||
       (message->bucket != kUnmappedBucket && message->bucket >= state.bucket_mapping->buckets())))
    return false;
  if (state.layout && message->slot < kSlotCount && !state.moves.local.contains(message->slot) &&
      state.layout->Owner(message->slot) != state.policy.resource.partition)
    return false;
  message->offset = offset;
  message->body_offset = body_offset;
  return true;
}
constexpr size_t kChunk = 256 << 10;

template <size_t N> string_view AsBytes(const array<uint8_t, N>& value) {
  return {reinterpret_cast<const char*>(value.data()), value.size()};
}

string Encode(const QueueState& image, int64_t resume_at, string_view cluster_id) {
  const bool routed = image.layout || image.routed_records;
  const bool retry = routed || UsesRetryFormat(image);
  string bytes(image.moves.revision   ? kMoveMagic
               : image.layout         ? kLayoutMagic
               : routed               ? kRoutedMagic
               : retry                ? kRetryMagic
               : image.receipt_policy ? kReceiptMagic
                                      : kMagic);
  PutString(cluster_id, &bytes);
  PutBlob(image.Initialization(), &bytes);
  if (image.layout) {
    image.layout->Encode(&bytes);
    Put(image.legacy_end, &bytes);
    image.credits.Encode(&bytes);
    if (image.moves.revision)
      image.moves.Encode(&bytes);
  }
  Put<uint64_t>(image.applied, &bytes);
  Put<uint64_t>(resume_at, &bytes);
  Put<uint64_t>(image.trim_cut, &bytes);
  Put<uint64_t>(image.trim_end, &bytes);
  Put(image.next_sequence, &bytes);
  Put(image.next_delivery, &bytes);
  if (retry)
    Put<uint8_t>(image.receipt_policy.has_value(), &bytes);
  if (image.receipt_policy) {
    image.receipt_policy->Encode(&bytes);
    Put(image.receipt_time, &bytes);
  }
  if (retry) {
    Put<uint8_t>(image.retry_configured, &bytes);
    image.retry.Encode(&bytes);
    Put(image.lease_time, &bytes);
    Put(image.next_failed, &bytes);
  }
  Put<uint64_t>(image.messages.size(), &bytes);
  for (const auto& [sequence, message] : image.messages)
    PutMessage(sequence, message, retry, routed, image.bucket_mapping.has_value(), &bytes);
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
    if (routed)
      Put(receipt.slot, &bytes);
    if (image.receipt_policy)
      Put(receipt.recorded_at, &bytes);
  }
  Put<uint64_t>(image.acknowledged.size(), &bytes);
  for (const auto& [token, recorded_at] : image.acknowledged) {
    PutId(token, &bytes);
    if (image.receipt_policy)
      Put(recorded_at, &bytes);
  }
  if (retry) {
    Put<uint64_t>(image.failed.size(), &bytes);
    for (const auto& [position, entry] : image.failed) {
      Put(position, &bytes);
      PutMessage(entry.sequence, entry.message, retry, routed, image.bucket_mapping.has_value(),
                 &bytes);
      Put(static_cast<uint8_t>(entry.reason), &bytes);
      Put(entry.failed_at, &bytes);
    }
  }
  bytes.append(AsBytes(Digest(bytes)));
  return bytes;
}

bool ReadMessages(Reader* reader, bool retry, QueueState* state) {
  uint64_t count;
  int64_t last_offset = 0;
  if (!reader->Number(&count))
    return false;
  for (uint64_t i = 0; i < count; ++i) {
    uint64_t sequence;
    Message message{};
    if (!ReadMessage(reader, retry, *state, &sequence, &message) ||
        (!state->messages.empty() && sequence <= state->messages.rbegin()->first) ||
        message.offset < last_offset) {
      return false;
    }
    last_offset = message.offset;
    state->messages.emplace(sequence, message);
    if (message.available_at)
      state->delayed.emplace(message.available_at, sequence);
    else
      state->ready.insert(sequence);
  }
  return true;
}

bool ReadFailed(Reader* reader, QueueState* state) {
  uint64_t count, last = 0;
  if (!reader->Number(&count) || count > state->retry.max_failed)
    return false;
  for (uint64_t i = 0; i < count; ++i) {
    uint64_t position;
    FailedMessage entry{};
    uint8_t reason;
    if (!reader->Number(&position) || position <= last || position >= state->next_failed ||
        !ReadMessage(reader, true, *state, &entry.sequence, &entry.message) ||
        state->messages.contains(entry.sequence) || !reader->Number(&reason) || reason == 0 ||
        reason > static_cast<uint8_t>(FailReason::kTerminated) || !reader->Number(&entry.failed_at))
      return false;
    last = position;
    entry.reason = static_cast<FailReason>(reason);
    state->failed.emplace(position, entry);
  }
  state->RebuildFailedIndex();
  return true;
}

bool ReadTables(Reader* reader, QueueState* state) {
  uint64_t count;
  if (!reader->Number(&count) || count > state->LeaseLimit())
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
  for (auto [available_at, sequence] : state->delayed) {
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
        (state->routed_records && (!reader->Number(&receipt.slot) || receipt.slot > kSlotCount)) ||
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
  return true;
}

absl::StatusOr<QueueState> Decode(string_view bytes, raft::LogPosition cut, QueuePolicy policy,
                                  string_view cluster_id) {
  const bool moved = bytes.starts_with(kMoveMagic);
  const bool layout = moved || bytes.starts_with(kLayoutMagic);
  const bool routed = layout || bytes.starts_with(kRoutedMagic);
  const bool retry = routed || bytes.starts_with(kRetryMagic);
  bool windowed = bytes.starts_with(kReceiptMagic);
  if ((!retry && !windowed && !bytes.starts_with(kMagic)) || bytes.size() <= kMagic.size() + 32)
    return absl::DataLossError("Invalid queue snapshot version");
  auto digest = bytes.substr(bytes.size() - 32);
  bytes.remove_suffix(digest.size());
  if (AsBytes(Digest(bytes)) != digest)
    return absl::DataLossError("Queue snapshot SHA256 mismatch");

  QueueState state(policy);
  state.routed_records = routed;
  Reader reader(bytes.substr(kMagic.size()));
  string_view cluster, init;
  uint64_t offset, resume, trim, trim_end;
  if (!reader.String(&cluster) || !reader.Blob(&init) || cluster != cluster_id ||
      init != state.Initialization())
    return absl::DataLossError("Queue snapshot identity or policy differs from the queue");
  if (layout) {
    auto assignment = PartitionLayout::Decode(&reader);
    if (!assignment || !state.BindLayout(*std::move(assignment)) ||
        policy.resource.partition < state.layout->first ||
        state.layout->max_inflight != policy.max_inflight || !reader.Number(&state.legacy_end) ||
        !state.credits.Decode(&reader, *state.layout, policy.resource.partition) ||
        (moved && !state.moves.Decode(&reader, *state.layout, policy.resource.partition)))
      return absl::DataLossError("Invalid partition layout in queue snapshot");
  }
  if (!reader.Number(&offset) || !reader.Number(&resume) || !reader.Number(&trim) ||
      !reader.Number(&trim_end) || !reader.Number(&state.next_sequence) ||
      !reader.Number(&state.next_delivery) || state.next_sequence == 0 ||
      state.legacy_end > state.next_sequence || state.next_delivery == 0 ||
      offset != uint64_t(cut.end_offset) || resume > INT64_MAX || resume <= offset ||
      trim >= offset || trim_end > offset || ((trim == 0) != (trim_end == 0)) ||
      (trim != 0 && trim_end <= trim))
    return absl::DataLossError("Invalid queue snapshot bounds");

  state.applied = state.recovery_cut = offset;
  state.recovery_end = resume;
  state.trim_cut = trim;
  state.trim_end = trim_end;
  state.initialized = true;
  if (retry) {
    uint8_t has_receipts;
    if (!reader.Number(&has_receipts) || has_receipts > 1)
      return absl::DataLossError("Invalid queue snapshot receipt flag");
    windowed = has_receipts;
  }
  if (windowed) {
    ReceiptPolicy receipts;
    if (!ReceiptPolicy::Decode(&reader, &receipts) || !reader.Number(&state.receipt_time))
      return absl::DataLossError("Invalid queue receipt policy or clock in snapshot");
    state.receipt_policy = receipts;
  }
  if (retry) {
    uint8_t configured;
    if (!reader.Number(&configured) || configured > 1 ||
        !RetryPolicy::Decode(&reader, &state.retry) || !reader.Number(&state.lease_time) ||
        !reader.Number(&state.next_failed) || state.next_failed == 0)
      return absl::DataLossError("Invalid queue retry policy in snapshot");
    state.retry_configured = configured;
  }
  if (!FitsSnapshotBudget(state.receipt_policy, state.retry, policy.max_log_bytes))
    return absl::DataLossError("Queue snapshot policies exceed the disk budget");
  if (!ReadMessages(&reader, retry, &state) || !ReadTables(&reader, &state) ||
      (retry && !ReadFailed(&reader, &state)) || !reader.remaining().empty() ||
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

absl::StatusOr<PendingQueueSnapshot> BeginQueueSnapshot(const QueueState& image, int64_t resume_at,
                                                        int64_t hw,
                                                        const raft::MembershipHistory& membership,
                                                        const raft::PartitionLog& log) {
  if (!image.initialized || image.applied <= log.StartOffset() || resume_at <= image.applied ||
      resume_at > hw)
    return absl::InvalidArgumentError("Invalid committed queue snapshot cut");

  auto last = log.Read(image.applied - 1, image.applied, 0);
  if (!last.ok())
    return last.status();
  auto info = raft::DecodeRecordBatch(*last);
  if (!info.ok())
    return info.status();
  if (info->end.end_offset != image.applied)
    return absl::DataLossError("Queue snapshot cut is not a batch boundary");
  auto header = membership.SnapshotHeader(info->end, info->timestamp_ms, info->timestamp_ms);
  if (!header.ok())
    return header.status();
  auto used = log.StorageBytes();
  if (!used.ok())
    return used.status();
  return PendingQueueSnapshot{info->end, info->timestamp_ms, *std::move(header), *used, resume_at};
}

absl::Status BuildQueueSnapshot(const QueueState& image, string_view cluster_id,
                                PendingQueueSnapshot* pending, const raft::PartitionLog& log) {
  using Clock = chrono::steady_clock;
  const auto started = Clock::now();
  auto us = [&] {
    return chrono::duration_cast<chrono::microseconds>(Clock::now() - started).count();
  };
  auto header_info = raft::DecodeRecordBatch(pending->header);
  if (!header_info.ok())
    return header_info.status();
  const auto cut = pending->cut;
  const auto now = pending->timestamp_ms;
  string image_bytes = Encode(image, pending->resume_at, cluster_id);
  string bytes = std::move(pending->header);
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
  if (pending->used > image.policy.max_log_bytes ||
      bytes.size() > image.policy.max_log_bytes - pending->used)
    return absl::ResourceExhaustedError("Insufficient disk budget for a temporary queue snapshot");
  const auto encoded = us();

  // BeginSnapshot only creates a temporary file. It reads immutable directory state.
  auto writer = log.BeginSnapshot(cut, bytes.size());
  if (!writer.ok())
    return writer.status();
  if (auto s = (*writer)->Append(0, bytes); !s.ok())
    return s;
  const auto written = us();
  if (auto s = (*writer)->Prepare([&](const auto& source) {
        return ValidateQueueSnapshot(source, image.policy, cluster_id);
      });
      !s.ok())
    return s;
  VLOG(1) << "Stream queue snapshot " << bytes.size() << " bytes: encode " << encoded
          << " us, write " << written - encoded << " us, validate and sync " << us() - written
          << " us";
  pending->writer = *std::move(writer);
  return absl::OkStatus();
}

absl::Status WriteQueueSnapshot(const QueueState& image, int64_t resume_at, int64_t hw,
                                string_view cluster_id, const raft::MembershipHistory& membership,
                                raft::PartitionLog* log) {
  auto pending = BeginQueueSnapshot(image, resume_at, hw, membership, *log);
  if (!pending.ok())
    return pending.status();
  if (auto s = BuildQueueSnapshot(image, cluster_id, &*pending, *log); !s.ok())
    return s;
  return log->InstallSnapshot(pending->writer.get(), hw);
}

}  // namespace dfly::stream
