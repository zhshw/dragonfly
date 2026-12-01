// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/queue_node.h"

#include <absl/strings/str_cat.h>
#include <openssl/rand.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <list>

#include "base/logging.h"
#include "server/cluster/raft/log/partition_log.h"
#include "server/cluster/raft/quorum/campaign.h"
#include "server/cluster/raft/quorum/fetch_replication.h"
#include "server/cluster/raft/runtime/group.h"
#include "server/cluster/raft/transport/raft_listener.h"
#include "server/stream/listener.h"
#include "server/stream/nats_session.h"
#include "server/stream/queue_snapshot.h"
#include "server/stream/queue_state.h"
#include "util/accept_server.h"
#include "util/fibers/pool.h"

namespace dfly::stream {
namespace {
using namespace std;
using namespace chrono;
namespace raft = cluster::raft;
using raft::RaftGroup;

constexpr size_t kMaxQueued = 256;
constexpr auto kCommitTimeout = seconds(5);

// One in-flight batch carries at most this many records and replicates within one Stream frame.
constexpr size_t kMaxBatchRecords = 256;

// Upper bound for the framing of one record inside a multi-record batch.
constexpr uint64_t kRecordOverhead = 24;

// Reserve enough for one Lease and one terminal operation per remaining attempt, including
// record batch framing when those operations cannot be batched.
constexpr uint64_t kControlBytesPerMessage = kMaxAttempts * 2 * 160;
constexpr size_t kSnapshotReplayBytes = 1 << 20;
constexpr uint32_t kDeliveryFields = 8 + 16 + 4 + 8 + 4;
constexpr uint32_t kNatsDeliveryFields = 3 * sizeof(uint64_t);
using TimePoint = steady_clock::time_point;

uint64_t WallMs() {
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

string Sequences(uint64_t first, uint16_t count, optional<bool> duplicate = nullopt) {
  auto reply = StatusPayload(Code::kOk);
  Put(count, &reply);
  for (uint16_t i = 0; i < count; ++i)
    Put(first + i, &reply);
  if (duplicate)
    Put<uint8_t>(*duplicate, &reply);
  return reply;
}

struct ClientRequest {
  Request request;
  shared_ptr<const atomic_bool> closed;
  Listener::Reply reply;
  TimePoint wait_until;
};

struct Outcome {
  Listener::Reply reply;
  string success;
  uint64_t lease_until = 0;
};

struct Proposal {
  int64_t end;
  int32_t term;
  TimePoint deadline;
  vector<Outcome> outcomes;
  bool lease = false;
};

// Records of the next batch. Each record is validated against the applied state and the
// effects of the earlier records in the same batch, in the order apply will replay them.
struct Plan {
  vector<string> values;
  vector<Outcome> outcomes;
  uint64_t bytes = raft::kBatchHeaderSize;
  set<Id> enqueues;
  set<Id> tokens;
  uint64_t messages = 0;
  uint64_t next_sequence = 0;
  bool lease = false;
  bool closed = false;

  bool Fits(size_t value_size) {
    closed |= values.size() >= kMaxBatchRecords ||
              bytes + value_size + kRecordOverhead > uint64_t(kMaxFrame);
    return !closed;
  }
  void Add(string value, Outcome outcome) {
    bytes += value.size() + kRecordOverhead;
    values.push_back(std::move(value));
    outcomes.push_back(std::move(outcome));
  }
};

struct Delivery {
  uint64_t sequence;
  Id token;
  Message message;
  string body;
  size_t received = 0;
};

struct Take {
  int32_t term;
  uint64_t generation;
  ClientRequest client;
  vector<Delivery> deliveries;
  size_t read_index = 0;
  bool read_pending = false;
  bool read_error = false;
};

class Queue {
 public:
  Queue(QueuePolicy policy, ReceiptPolicy receipts, string cluster_id,
        raft::VoterConnections addresses)
      : state_(policy),
        configured_receipts_(receipts),
        cluster_id_(std::move(cluster_id)),
        addresses_(std::move(addresses)) {
  }

  void Attach(RaftGroup* group) {
    group_ = group;
    group_->SetDataDriver(
        [this](RaftGroup::State state, bool unavailable) { return Drive(state, unavailable); });
  }

  absl::Status Apply(const raft::PartitionLog& log, int64_t hw) {
    if (state_.applied < log.StartOffset()) {
      auto status = LoadCut(log, &state_);
      if (!status.ok())
        return status;
      disk_usage_.reset();

      // A background build still reads the replay image. Its result is discarded on completion.
      if (historical_replay_ && historical_replay_->building)
        historical_replay_->generation = UINT64_MAX;
      else
        historical_replay_.reset();
    }
    return state_.Apply(log, hw);
  }

  absl::Status ValidateSnapshot(const raft::SnapshotWriter& writer) const {
    return ValidateQueueSnapshot(writer, state_.policy, cluster_id_);
  }

  bool Submit(Request request, shared_ptr<const atomic_bool> closed, Listener::Reply reply) {
    auto wait = steady_clock::now() +
                (request.op == Op::kTake ? milliseconds(request.wait_ms) : kCommitTimeout);
    return group_->TryDispatch([this, client = ClientRequest{std::move(request), std::move(closed),
                                                             std::move(reply), wait}]() mutable {
      if (client.closed->load(memory_order_acquire))
        return;
      if (waiting_.size() == kMaxQueued) {
        client.reply(ErrorPayload(Code::kBusy, "Partition request queue is full"));
        return;
      }
      waiting_.push_back(std::move(client));
      group_->WakeData();
    });
  }

 private:
  enum class Admission { kAdded, kReplied, kDeferred };

  optional<TimePoint> Drive(RaftGroup::State raft_state, bool unavailable);
  string Info(RaftGroup::State raft_state, bool ready);
  string Redirect(RaftGroup::State raft_state) const;
  void PutLeader(RaftGroup::State state, string* reply) const;
  void Propose(RaftGroup::State state, Plan plan);
  void Propose(RaftGroup::State state, string value);
  Admission PlanEnqueue(RaftGroup::State state, ClientRequest* client, uint64_t receipt_now,
                        Plan* plan);
  Admission PlanAck(ClientRequest* client, uint64_t receipt_now, Plan* plan);
  void StartTake(RaftGroup::State state, ClientRequest client);
  bool ReadTake(RaftGroup::State state, bool leader);
  void PlanLease(Plan* plan, uint64_t lease_now);
  void Expire(RaftGroup::State state, uint64_t now_ms);
  absl::Status LoadCut(const raft::PartitionLog& log, QueueState* state) const;
  absl::StatusOr<bool> Compact(RaftGroup::State state, int64_t hw);
  absl::StatusOr<uint64_t> StorageBytes(const raft::PartitionLog& log);

  QueueState state_;
  const ReceiptPolicy configured_receipts_;
  ReceiptClock receipt_clock_;
  ReceiptClock lease_clock_;
  const string cluster_id_;
  raft::VoterConnections addresses_;
  RaftGroup* group_ = nullptr;
  list<ClientRequest> waiting_;
  optional<Proposal> pending_;
  optional<Take> take_;
  struct DiskUsage {
    uint64_t measured;
    uint64_t applied_bytes;
    uint64_t generation;
  };
  optional<DiskUsage> disk_usage_;
  struct HistoricalReplay {
    QueueState image;
    int64_t cut;
    uint64_t generation;

    // Set while the background thread builds the snapshot file. The image stays unchanged.
    bool building = false;
    optional<absl::Status> built;
    optional<PendingQueueSnapshot> snapshot;
    int64_t planned_us = 0;
  };
  optional<HistoricalReplay> historical_replay_;
  optional<TimePoint> compact_retry_;
};

absl::Status Queue::LoadCut(const raft::PartitionLog& log, QueueState* state) const {
  auto cut = log.SnapshotAtOrBefore(log.StartOffset());
  if (!cut || cut->end_offset != log.StartOffset())
    return absl::DataLossError("Missing queue snapshot at retained start");
  auto image = ReadQueueSnapshot(log, *cut, state->policy, cluster_id_);
  if (!image.ok())
    return image.status();
  *state = *std::move(image);
  return absl::OkStatus();
}

absl::StatusOr<bool> Queue::Compact(RaftGroup::State state, int64_t hw) {
  auto& log = state.log;

  // Each round blocks the partition owner. Log the rounds that write or remove files.
  const auto started = steady_clock::now();
  auto elapsed_us = [&] {
    return duration_cast<microseconds>(steady_clock::now() - started).count();
  };
  auto cut = log.SnapshotAtOrBefore(state_.trim_cut);
  if (historical_replay_ && historical_replay_->building)
    return false;
  if (historical_replay_ && historical_replay_->built &&
      (historical_replay_->cut != state_.trim_cut ||
       historical_replay_->generation != log.content_generation()))
    historical_replay_.reset();
  if (!cut || cut->end_offset != state_.trim_cut) {
    if (!historical_replay_ || historical_replay_->cut != state_.trim_cut ||
        historical_replay_->generation != log.content_generation()) {
      QueueState image(state_.policy);
      if (log.StartOffset() != 0) {
        if (auto s = LoadCut(log, &image); !s.ok())
          return s;
      }
      historical_replay_ =
          HistoricalReplay{std::move(image), state_.trim_cut, log.content_generation()};
    }
    auto& image = historical_replay_->image;
    if (auto s = image.Apply(log, state_.trim_cut, kSnapshotReplayBytes); !s.ok())
      return s;
    if (image.applied < state_.trim_cut)
      return false;
    auto& replay = *historical_replay_;
    if (!replay.built) {
      // Encoding, writing, validating and syncing the file run off the owner.
      auto pending =
          BeginQueueSnapshot(image, state_.trim_end, hw, state.replication.membership(), log);
      if (!pending.ok())
        return pending.status();
      replay.snapshot = *std::move(pending);
      replay.building = true;
      replay.planned_us = elapsed_us();
      group_->Encode(
          [this, &log] {
            auto& replay = *historical_replay_;
            replay.built = BuildQueueSnapshot(replay.image, cluster_id_, &*replay.snapshot, log);
          },
          [this] { historical_replay_->building = false; });
      return false;
    }
    if (!replay.built->ok()) {
      auto status = *replay.built;
      historical_replay_.reset();
      return status;
    }
    if (auto s = log.InstallSnapshot(replay.snapshot->writer.get(), hw); !s.ok())
      return s;
    LOG(INFO) << "Stream queue snapshot at " << state_.trim_cut << ": " << image.messages.size()
              << " messages, " << image.enqueues.size() + image.acknowledged.size()
              << " receipts, owner blocked " << replay.planned_us + elapsed_us() << " us";
    cut = log.SnapshotAtOrBefore(state_.trim_cut);
  } else {
    // Resume if the process died after the snapshot was published, before truncating.
    auto image = ReadQueueSnapshot(log, *cut, state_.policy, cluster_id_);
    if (!image.ok())
      return image.status();
    if (image->recovery_end != state_.trim_end)
      return absl::DataLossError("Frozen queue snapshot has a different TrimPrefix boundary");
  }
  if (!cut || cut->end_offset != state_.trim_cut)
    return absl::DataLossError("Missing expected queue snapshot after publishing");
  historical_replay_.reset();
  disk_usage_.reset();
  const auto delete_started = elapsed_us();
  if (auto s = log.DeleteBeforeSnapshot(*cut, hw); !s.ok())
    return s;
  LOG(INFO) << "Stream queue log start " << state_.trim_cut << ": removal blocked "
            << elapsed_us() - delete_started << " us";
  return true;
}

absl::StatusOr<uint64_t> Queue::StorageBytes(const raft::PartitionLog& log) {
  // Admission is serialized at a fully applied end. Reuse the disk measurement until
  // truncation or snapshot installation changes the files independently of replay.
  if (!disk_usage_ || disk_usage_->generation != log.content_generation()) {
    auto measured = log.StorageBytes();
    if (!measured.ok())
      return measured.status();
    disk_usage_ = DiskUsage{*measured, state_.log_bytes, log.content_generation()};
  }
  return disk_usage_->measured + (state_.log_bytes - disk_usage_->applied_bytes);
}

void Queue::PutLeader(RaftGroup::State state, string* reply) const {
  auto id = state.election.state().election.leader_id;
  auto address = id ? addresses_.find(*id) : addresses_.end();
  PutString(address == addresses_.end() ? string_view{} : address->second.host, reply);
  Put<uint16_t>(address == addresses_.end() ? 0 : address->second.port, reply);
}

string Queue::Info(RaftGroup::State state, bool ready) {
  auto reply = StatusPayload(Code::kOk);
  const auto& election = state.election.state();
  PutId(state_.policy.resource.queue, &reply);
  Put(state_.policy.resource.partition, &reply);
  Put<uint32_t>(max(election.election.epoch, 0), &reply);
  uint8_t role = election.role == raft::QuorumRole::kLeader     ? 2
                 : election.role == raft::QuorumRole::kFollower ? 1
                                                                : 0;
  Put(role, &reply);
  Put<uint8_t>(ready, &reply);
  PutLeader(state, &reply);
  Put(kMaxMessage, &reply);
  Put<uint64_t>(kCommitTimeout.count() * 1000, &reply);
  Put<uint64_t>(kCommitTimeout.count() * 1000, &reply);
  Put<uint64_t>(state_.Recovered() ? state_.ready.size() : 0, &reply);
  Put<uint64_t>(state_.Recovered() ? state_.leased.size() : 0, &reply);
  auto bytes = ready && !state.log.IoPending() && state.log.End().end_offset == state_.applied
                   ? StorageBytes(state.log)
                   : state.log.StorageBytes();
  if (!bytes.ok())
    return ErrorPayload(Code::kUnavailable, "Queue storage usage unavailable");
  Put(*bytes, &reply);
  return reply;
}

string Queue::Redirect(RaftGroup::State state) const {
  auto reply = ErrorPayload(Code::kNotLeader, "Current node is not the queue leader");
  Put<uint32_t>(max(state.election.state().election.epoch, 0), &reply);
  PutLeader(state, &reply);
  return reply;
}

void Queue::Propose(RaftGroup::State state, Plan plan) {
  const int32_t term = state.election.state().election.epoch;
  const int64_t offset = state.log.End().end_offset;
  auto fail = [&plan](Code code, string_view message) {
    for (auto& outcome : plan.outcomes) {
      if (outcome.reply)
        outcome.reply(ErrorPayload(code, message));
    }
  };
  auto batch = raft::MakeDataBatch(offset, term, WallMs(), plan.values);
  if (!batch.ok())
    return fail(Code::kBadRequest, "Queue batch exceeds the log batch limit");
  bool uncertain = false;
  auto status = state.replication.Append(std::move(*batch), term, &uncertain);
  if (!status.ok())
    return fail(uncertain ? Code::kOutcomeUnknown : Code::kUnavailable,
                "Queue append did not complete");
  pending_.emplace(Proposal{offset + int64_t(plan.values.size()), term,
                            steady_clock::now() + kCommitTimeout, std::move(plan.outcomes),
                            plan.lease});
}

void Queue::Propose(RaftGroup::State state, string value) {
  Plan plan;
  plan.Add(std::move(value), {});
  Propose(state, std::move(plan));
}

Queue::Admission Queue::PlanEnqueue(RaftGroup::State raft_state, ClientRequest* client,
                                    uint64_t receipt_now, Plan* plan) {
  const auto& request = client->request;
  auto value = EncodeEnqueue(request);
  auto existing = state_.enqueues.find(request.request_id);
  if (existing != state_.enqueues.end()) {
    const auto& r = existing->second;
    client->reply(
        r.digest == Digest(value)
            ? Sequences(r.first, r.count, request.nats_metadata ? optional{true} : nullopt)
            : ErrorPayload(Code::kIdempotencyConflict, "Request ID reused"));
    return Admission::kReplied;
  }

  // A retry of a request in this batch is answered from its receipt after the batch applies.
  if (plan->closed || plan->enqueues.contains(request.request_id))
    return Admission::kDeferred;
  if (!state_.CanReserveReceipts(request.count, plan->enqueues.size(), plan->messages)) {
    client->reply(ErrorPayload(Code::kQueueFull, "Queue receipt budget reached"));
    return Admission::kReplied;
  }
  if (state_.receipt_policy)
    Put(receipt_now, &value);
  if (raft::kBatchHeaderSize + value.size() + kRecordOverhead > kMaxFrame) {
    client->reply(ErrorPayload(Code::kBadRequest, "Queue batch exceeds the replication limit"));
    return Admission::kReplied;
  }
  if (!plan->Fits(value.size()))
    return Admission::kDeferred;
  uint64_t reserved =
      (state_.messages.size() + plan->messages + request.count) * kControlBytesPerMessage;
  auto used = StorageBytes(raft_state.log);
  if (!used.ok()) {
    client->reply(ErrorPayload(Code::kUnavailable, "Queue storage usage unavailable"));
    return Admission::kReplied;
  }
  const auto budget = state_.policy.max_log_bytes;
  uint64_t scratch = state_.receipt_policy ? state_.receipt_policy->SnapshotBudget() : 0;
  const uint64_t bytes = plan->bytes + value.size() + kRecordOverhead;
  if (*used > budget || bytes + reserved + kLogHeadroom + scratch > budget - *used) {
    client->reply(ErrorPayload(Code::kQueueFull, "Queue log budget reached"));
    return Admission::kReplied;
  }
  auto success = Sequences(plan->next_sequence, request.count,
                           request.nats_metadata ? optional{false} : nullopt);
  plan->next_sequence += request.count;
  plan->messages += request.count;
  plan->enqueues.insert(request.request_id);
  plan->Add(std::move(value), {std::move(client->reply), std::move(success)});
  return Admission::kAdded;
}

Queue::Admission Queue::PlanAck(ClientRequest* client, uint64_t receipt_now, Plan* plan) {
  const auto& request = client->request;

  // A token may finish only once per batch. Later ACKs see the applied result.
  if (plan->closed ||
      ranges::any_of(request.tokens, [&](const Id& token) { return plan->tokens.contains(token); }))
    return Admission::kDeferred;
  string response = StatusPayload(Code::kOk);
  Put(request.count, &response);
  set<Id> active;
  for (const auto& token : request.tokens) {
    bool pending = state_.leased.contains(token);
    if (pending)
      active.insert(token);
    Put<uint16_t>(
        static_cast<uint16_t>(pending || state_.acknowledged.contains(token) ? Code::kOk
                                                                             : Code::kStaleToken),
        &response);
  }
  if (active.empty()) {
    client->reply(std::move(response));
    return Admission::kReplied;
  }
  auto value = RecordValue(Record::kAck);
  Put<uint16_t>(active.size(), &value);
  for (const auto& token : active)
    PutId(token, &value);
  if (state_.receipt_policy)
    Put(receipt_now, &value);
  if (!plan->Fits(value.size()))
    return Admission::kDeferred;
  plan->tokens.insert(active.begin(), active.end());
  plan->Add(std::move(value), {std::move(client->reply), std::move(response)});
  return Admission::kAdded;
}

void Queue::Expire(RaftGroup::State raft_state, uint64_t now_ms) {
  vector<Id> expired;
  for (const auto& [expires_at, token] : state_.expirations) {
    if (expires_at > now_ms || expired.size() == kMaxBatch)
      break;
    expired.push_back(token);
  }
  auto value = RecordValue(Record::kExpire);
  Put(now_ms, &value);
  Put<uint16_t>(expired.size(), &value);
  for (const auto& token : expired)
    PutId(token, &value);
  Propose(raft_state, std::move(value));
}

void Queue::StartTake(RaftGroup::State state, ClientRequest client) {
  size_t count =
      min<size_t>(client.request.count, state_.policy.max_inflight - state_.leased.size());
  uint32_t size = 4;
  const uint32_t fields =
      kDeliveryFields + (client.request.nats_metadata ? kNatsDeliveryFields : 0);
  vector<Delivery> deliveries;
  for (uint64_t sequence : state_.ready) {
    if (deliveries.size() == count)
      break;
    const auto& message = state_.messages.at(sequence);
    uint32_t required = size + fields + message.length;
    if (required > client.request.max_response_bytes) {
      if (deliveries.empty()) {
        auto reply = ErrorPayload(Code::kResponseTooSmall, "First queue message exceeds budget");
        Put(required, &reply);
        client.reply(std::move(reply));
        return;
      }
      break;
    }
    Id token;
    if (RAND_bytes(token.data(), token.size()) != 1 || state_.leased.contains(token) ||
        state_.acknowledged.contains(token) ||
        ranges::any_of(deliveries, [&](const Delivery& d) { return d.token == token; })) {
      client.reply(ErrorPayload(Code::kUnavailable, "Could not generate queue token"));
      return;
    }
    size = required;
    deliveries.push_back({sequence, token, message, string(message.length, '\0')});
  }
  take_.emplace(Take{state.election.state().election.epoch, state.log.content_generation(),
                     std::move(client), std::move(deliveries)});
}

// Returns true once every body has been read. Reads use only committed bytes, so they can
// overlap the batch in flight. The Lease record joins the next batch.
bool Queue::ReadTake(RaftGroup::State state, bool leader) {
  auto& take = *take_;
  if (take.read_pending)
    return false;
  if (take.client.closed->load(memory_order_acquire)) {
    take_.reset();
    return false;
  }
  if (!leader || take.term != state.election.state().election.epoch ||
      take.generation != state.log.content_generation() || take.read_error) {
    take.client.reply(ErrorPayload(Code::kUnavailable, "Queue read interrupted"));
    take_.reset();
    return false;
  }
  while (take.read_index < take.deliveries.size()) {
    auto& delivery = take.deliveries[take.read_index];
    if (delivery.received == delivery.body.size()) {
      ++take.read_index;
      continue;
    }
    auto dest = span(delivery.body).subspan(delivery.received);
    auto extent =
        state.log.OpenReadExtent(delivery.message.offset, state_.applied,
                                 delivery.message.body_offset + delivery.received, dest.size());
    if (!extent.ok()) {
      take.client.reply(ErrorPayload(Code::kUnavailable, "Committed queue body is unavailable"));
      take_.reset();
      return false;
    }
    take.read_pending = true;
    group_->Read(extent->fd, extent->offset, dest,
                 [this, fd = extent->fd, size = dest.size()](int result) {
                   close(fd);
                   auto& take = *take_;
                   take.read_pending = false;
                   if (result == -EINTR)
                     return;
                   if (result <= 0 || static_cast<size_t>(result) > size)
                     take.read_error = true;
                   else
                     take.deliveries[take.read_index].received += result;
                 });
    return false;
  }
  return true;
}

void Queue::PlanLease(Plan* plan, uint64_t lease_now) {
  auto& take = *take_;

  // The record carries the replicated lease clock. Clients receive the local wall-clock deadline.
  uint64_t deadline = lease_now + state_.policy.lease_ms;
  uint64_t wall_deadline = WallMs() + state_.policy.lease_ms;
  uint16_t count = take.deliveries.size();
  auto value = RecordValue(Record::kLease);
  Put(deadline, &value);
  Put(count, &value);
  auto reply = StatusPayload(Code::kOk);
  Put(count, &reply);
  uint64_t delivery_sequence = state_.next_delivery;
  for (const auto& delivery : take.deliveries) {
    Put(delivery.sequence, &value);
    PutId(delivery.token, &value);
    Put(delivery.sequence, &reply);
    PutId(delivery.token, &reply);
    Put(delivery.message.attempt + 1, &reply);
    Put(wall_deadline, &reply);
    PutBlob(delivery.body, &reply);
    if (take.client.request.nats_metadata) {
      Put(delivery_sequence++, &reply);
      Put(delivery.message.enqueued_ms, &reply);
      Put<uint64_t>(state_.ready.size() - count, &reply);
    }
  }
  plan->lease = true;
  plan->Add(std::move(value), {std::move(take.client.reply), std::move(reply), deadline});
  take_.reset();
}

optional<TimePoint> Queue::Drive(RaftGroup::State raft_state, bool unavailable) {
  const auto now = steady_clock::now();
  const auto& election = raft_state.election.state();
  const auto hw = raft_state.replication.HighWatermark();
  bool leader = !unavailable && election.role == raft::QuorumRole::kLeader;
  const bool applied = hw && *hw == state_.applied;
  optional<TimePoint> next;
  auto wake_at = [&](TimePoint deadline) {
    if (!next || deadline < *next)
      next = deadline;
  };

  if (!unavailable && applied && state_.Recovered() && !take_ && !raft_state.log.IoPending() &&
      state_.trim_cut > raft_state.log.StartOffset()) {
    if (!compact_retry_ || now >= *compact_retry_) {
      auto compacted = Compact(raft_state, *hw);
      if (absl::IsResourceExhausted(compacted.status()) && raft_state.log.io_failure().ok()) {
        compact_retry_ = now + seconds(1);
      } else if (!compacted.ok()) {
        LOG(ERROR) << "Stream queue compaction: " << compacted.status();
        raft_state.replication.DurableFailure(compacted.status()).IgnoreError();
        unavailable = true;
        leader = false;
      } else if (*compacted) {
        compact_retry_.reset();
      } else {
        compact_retry_ = now + milliseconds(1);
      }
    }
    if (compact_retry_)
      wake_at(*compact_retry_);
  }
  const bool activate_receipts = configured_receipts_.Valid() && !state_.receipt_policy;
  const bool ready = leader && applied && state_.Recovered() && !activate_receipts;
  const uint64_t receipt_now =
      ready && state_.receipt_policy
          ? receipt_clock_.Observe(election.election.epoch, state_.receipt_time, now)
          : state_.receipt_time;
  const auto receipt_expiry = state_.NextReceiptExpiry();

  // Lease deadlines use the replicated clock, so wall-clock steps and skew between leaders
  // cannot expire a lease early or delay its redelivery.
  const uint64_t lease_now =
      ready ? lease_clock_.Observe(election.election.epoch, state_.lease_time, now)
            : state_.lease_time;

  if (pending_) {
    if (!leader || pending_->term != election.election.epoch || pending_->deadline <= now) {
      for (auto& outcome : pending_->outcomes) {
        if (outcome.reply)
          outcome.reply(ErrorPayload(Code::kOutcomeUnknown, "Queue commit interrupted"));
      }
      pending_.reset();
    } else if (pending_->end <= state_.applied) {
      for (auto& outcome : pending_->outcomes) {
        if (!outcome.reply)
          continue;
        if (outcome.lease_until && outcome.lease_until <= lease_now)
          outcome.reply(ErrorPayload(Code::kOutcomeUnknown, "Queue lease expired during commit"));
        else
          outcome.reply(std::move(outcome.success));
      }
      pending_.reset();
    }
  }
  auto can_append = [&] {
    return leader && applied && state_.applied >= state_.recovery_end && !pending_ &&
           !raft_state.log.IoPending() && raft_state.log.End().end_offset == *hw;
  };

  // Body reads use committed bytes and continue while a batch is in flight.
  if (take_)
    ReadTake(raft_state, leader);

  bool maintenance = false;
  if (can_append()) {
    maintenance = true;
    if (!state_.initialized) {
      Propose(raft_state, state_.Initialization());
    } else if (activate_receipts) {
      auto policy = RecordValue(Record::kReceiptPolicy);
      configured_receipts_.Encode(&policy);
      Propose(raft_state, std::move(policy));
    } else if (ready && !state_.expirations.empty() &&
               state_.expirations.begin()->first <= lease_now) {
      Expire(raft_state, lease_now);
    } else if (receipt_expiry && *receipt_expiry <= receipt_now) {
      auto prune = RecordValue(Record::kPruneReceipts);
      Put(receipt_now, &prune);
      Propose(raft_state, std::move(prune));
    } else {
      maintenance = false;
      if (state_.trim_cut <= raft_state.log.StartOffset()) {
        auto cut = raft_state.log.ClosedSegmentCut(state_.ProtectedOffset());
        if (cut && cut->end_offset >= state_.initialization_end) {
          auto trim = RecordValue(Record::kTrimPrefix);
          Put<uint64_t>(cut->end_offset, &trim);
          Propose(raft_state, std::move(trim));
          maintenance = true;
        }
      }
    }
  }

  // Client records share one batch. Each is planned on the applied state plus earlier records.
  const bool writable = ready && !maintenance && can_append();
  Plan plan;
  plan.next_sequence = state_.next_sequence;
  auto plan_lease = [&] {
    if (writable && take_ && !plan.lease && ReadTake(raft_state, leader) &&
        plan.Fits(12 + take_->deliveries.size() * 24))
      PlanLease(&plan, lease_now);
  };
  plan_lease();
  for (auto it = waiting_.begin(); it != waiting_.end();) {
    auto& client = *it;
    const auto& request = client.request;
    optional<string> reply;
    if (client.closed->load(memory_order_acquire)) {
      it = waiting_.erase(it);
      continue;
    }
    if (request.resource != state_.policy.resource) {
      reply = ErrorPayload(Code::kUnknownPartition, "Unknown queue partition");
    } else if (request.op == Op::kInfo) {
      reply = Info(raft_state, ready);
    } else if (unavailable) {
      reply = ErrorPayload(Code::kUnavailable, "Queue partition unavailable");
    } else if (!leader) {
      reply = Redirect(raft_state);
    } else if (!ready) {
      reply = ErrorPayload(Code::kUnavailable, "Queue partition is recovering");
    }
    if (!reply && request.op == Op::kTake) {
      // A Lease in flight is not yet applied, so its messages still appear Ready.
      if (!take_ && (!pending_ || !pending_->lease) && !plan.lease && !state_.ready.empty() &&
          state_.leased.size() < state_.policy.max_inflight) {
        auto candidate = std::move(client);
        it = waiting_.erase(it);
        StartTake(raft_state, std::move(candidate));
        if (take_)
          ReadTake(raft_state, leader);
        plan_lease();
        continue;
      }
      if (client.wait_until <= now) {
        reply = StatusPayload(Code::kOk);
        Put<uint16_t>(0, &*reply);
      }
    } else if (!reply && writable) {
      auto admission = request.op == Op::kEnqueue
                           ? PlanEnqueue(raft_state, &client, receipt_now, &plan)
                           : PlanAck(&client, receipt_now, &plan);
      if (admission != Admission::kDeferred) {
        it = waiting_.erase(it);
        continue;
      }
    }
    if (!reply && request.op != Op::kTake && client.wait_until <= now)
      reply = ErrorPayload(Code::kBusy, "Queue request expired before admission");
    if (reply) {
      client.reply(std::move(*reply));
      it = waiting_.erase(it);
    } else {
      wake_at(client.wait_until);
      ++it;
    }
  }
  if (!plan.values.empty())
    Propose(raft_state, std::move(plan));
  if (pending_)
    wake_at(pending_->deadline);
  if (ready && receipt_expiry && can_append()) {
    uint64_t delay = *receipt_expiry > receipt_now ? *receipt_expiry - receipt_now : 1;
    wake_at(now + milliseconds(delay));
  }
  if (leader && !state_.expirations.empty() && !pending_) {
    uint64_t expiry = state_.expirations.begin()->first;
    uint64_t delay = expiry > lease_now ? expiry - lease_now : 1;
    wake_at(now + milliseconds(min<uint64_t>(delay, 500)));
  }
  return next;
}

}  // namespace

absl::Status RunQueue(QueueOptions options, util::ProactorPool* pool,
                      util::AcceptServer* acceptor) {
  namespace raft = cluster::raft;
  auto identity = raft::ReadRaftDirectory(options.dir);
  if (!identity.ok())
    return identity.status();
  if (identity->cluster_id != options.cluster_id || identity->node_id != options.node_id)
    return absl::FailedPreconditionError("Queue node identity differs from meta.properties");
  auto queue_id = raft::ParseDirectoryId(options.queue_id);
  if (!queue_id.ok())
    return queue_id.status();
  auto voters = raft::ParseVoterConnections(options.raft_voters);
  if (!voters.ok())
    return voters.status();
  auto raft_listen = raft::ParseBootstrapServers(options.raft_listen);
  auto listen = raft::ParseBootstrapServers(options.listen);
  auto addresses = raft::ParseVoterConnections(options.stream_voters);
  if (!addresses.ok())
    return addresses.status();
  if (voters->size() != 3 || addresses->size() != voters->size() ||
      !voters->contains(options.node_id) || !addresses->contains(options.node_id) ||
      !raft_listen.ok() || raft_listen->size() != 1 || !listen.ok() || listen->size() != 1 ||
      raft_listen->front() != voters->at(options.node_id) ||
      listen->front() != addresses->at(options.node_id)) {
    return absl::InvalidArgumentError(
        "Expected matching static raft and Stream endpoints for three voters");
  }
  set<uint16_t> ports;
  for (const auto& [id, endpoint] : *voters) {
    auto stream_address = addresses->find(id);
    if (stream_address == addresses->end() || stream_address->second.port == 0 ||
        stream_address->second.host != "127.0.0.1" || endpoint.host != "127.0.0.1" ||
        endpoint.port == 0 || !ports.insert(endpoint.port).second ||
        !ports.insert(stream_address->second.port).second) {
      return absl::InvalidArgumentError("Queue prototype requires distinct loopback endpoints");
    }
  }
  optional<raft::QuorumEndpoint> nats_address;
  if (!options.nats_listen.empty()) {
    auto parsed = raft::ParseBootstrapServers(options.nats_listen);
    if (!parsed.ok() || parsed->size() != 1 || parsed->front().host != "127.0.0.1" ||
        parsed->front().port == 0 || ports.contains(parsed->front().port)) {
      return absl::InvalidArgumentError("NATS listener requires a distinct loopback endpoint");
    }
    nats_address = parsed->front();
  }
  vector<string> nats_urls;
  if (!options.nats_voters.empty()) {
    auto parsed = raft::ParseVoterConnections(options.nats_voters);
    if (!nats_address || !parsed.ok() || parsed->size() != voters->size() ||
        !parsed->contains(options.node_id) || parsed->at(options.node_id) != *nats_address) {
      return absl::InvalidArgumentError("NATS voter endpoints must match the voters and listener");
    }
    for (const auto& [id, endpoint] : *parsed) {
      if (!voters->contains(id))
        return absl::InvalidArgumentError(
            "NATS voter endpoints must match the voters and listener");
      nats_urls.push_back(absl::StrCat(endpoint.host, ":", endpoint.port));
    }
  }
  if (options.credential.empty() || options.credential.size() > 1024 ||
      options.partition > INT32_MAX || options.lease_ms < 100 || options.lease_ms > 3600000 ||
      options.max_inflight == 0 || options.max_inflight > 65536 ||
      options.max_log_bytes < 2 * kLogHeadroom) {
    return absl::InvalidArgumentError("Invalid queue credential, partition, lease or capacity");
  }
  auto policy = QueuePolicy{{*queue_id, options.partition},
                            options.lease_ms,
                            options.max_inflight,
                            options.max_log_bytes};
  if (options.receipts != ReceiptPolicy{} && !options.receipts.FitsBudget(policy.max_log_bytes))
    return absl::InvalidArgumentError("Receipt windows and caps must fit the queue disk budget");
  Queue queue(policy, options.receipts, options.cluster_id, std::move(*addresses));
  auto submit = [&](auto request, auto closed, auto reply) {
    return queue.Submit(std::move(request), std::move(closed), std::move(reply));
  };
  Listener stream(options.credential, submit);
  optional<Listener> nats;
  if (nats_address)
    nats.emplace(
        std::move(options.credential), submit,
        NatsConfig{policy.resource, policy.lease_ms, policy.max_inflight, std::move(nats_urls)});
  auto opened = RaftGroup::Open(
      options.dir, *identity, RaftGroup::Kind::kQueue, options.partition, *voters, false,
      [&](const auto& log, int64_t hw) { return queue.Apply(log, hw); },
      [&](const auto& writer) { return queue.ValidateSnapshot(writer); },
      min<uint64_t>(policy.max_log_bytes / 4, SIZE_MAX));
  if (!opened.ok())
    return opened.status();

  auto& group = **opened;
  queue.Attach(&group);
  auto handlers = group.Handlers();
  handlers.add_voter = {};
  handlers.remove_voter = {};
  handlers.update_voter = {};
  raft::RaftServer peers(raft::kMaxRaftFrame, std::move(handlers));
  const auto& local = raft_listen->front();
  if (auto ec = peers.Listen(local.host, local.port, acceptor); ec)
    return absl::ErrnoToStatus(ec.value(), "Binding queue Raft listener");
  if (auto ec = stream.Listen(listen->front().host, listen->front().port); ec) {
    peers.Stop();
    return absl::ErrnoToStatus(ec.value(), "Binding Stream listener");
  }
  if (nats) {
    if (auto ec = nats->Listen(nats_address->host, nats_address->port); ec) {
      stream.Stop();
      peers.Stop();
      return absl::ErrnoToStatus(ec.value(), "Binding NATS compatibility listener");
    }
    LOG(INFO) << "Stream NATS I/O: Folly AsyncIoUringSocket / IoUringBackend on "
              << nats_address->host << ":" << nats_address->port;
  }
  LOG(INFO) << "Stream client I/O: Folly AsyncIoUringSocket / IoUringBackend on "
            << listen->front().host << ":" << listen->front().port;

  util::fb2::Done stopped;
  acceptor->TriggerOnBreakSignal([&] { stopped.Notify(); });
  acceptor->Run();
  group.Start(pool->GetNextProactor());
  stopped.Wait();
  if (nats)
    nats->Stop();
  stream.Stop();
  group.RequestStop();
  peers.Stop();
  group.Join();
  acceptor->Stop(true);
  acceptor->TriggerOnBreakSignal({});
  return absl::OkStatus();
}

}  // namespace dfly::stream
