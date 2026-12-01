// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include <gtest/gtest.h>
#include <stdlib.h>

#include "server/cluster/raft/log/record_batch.h"
#include "server/cluster/raft/quorum/membership_history.h"
#include "server/stream/queue_snapshot.h"

namespace dfly::stream {
namespace {
using namespace std;
namespace raft = cluster::raft;

class QueueStateTest : public testing::Test {
 protected:
  void SetUp() override {
    string path = (filesystem::temp_directory_path() / "dfly-queue-XXXXXX").string();
    ASSERT_NE(mkdtemp(path.data()), nullptr);
    dir_ = std::move(path);
    Reopen();
    Append(QueueState(policy_).Initialization());
  }

  void TearDown() override {
    log_.reset();
    if (!dir_.empty())
      filesystem::remove_all(dir_);
  }

  void Reopen() {
    log_.reset();
    auto opened = raft::PartitionLog::Open(dir_, 240);
    ASSERT_TRUE(opened.ok()) << opened.status();
    log_ = *std::move(opened);
  }

  void Append(string_view value, int64_t wall_time = 100, int32_t epoch = 1) {
    auto batch =
        raft::MakeSingleRecordBatch(log_->End().end_offset, epoch, wall_time, array{value});
    ASSERT_TRUE(batch.ok()) << batch.status();
    ASSERT_TRUE(log_->Append(*batch, epoch).ok());
  }

  string EnqueueValue(Id id, char fill) {
    Request request{};
    request.request_id = id;
    request.messages.emplace_back(480, fill);
    return EncodeEnqueue(request);
  }

  void Enqueue(Id id, char fill, optional<uint64_t> receipt_time = nullopt) {
    auto value = EnqueueValue(id, fill);
    if (receipt_time)
      Put(*receipt_time, &value);
    Append(value);
  }

  void Lease(Id token, uint64_t sequence = 1, uint64_t expires_at = 500) {
    string lease = RecordValue(Record::kLease);
    Put<uint64_t>(expires_at, &lease);
    Put<uint16_t>(1, &lease);
    Put(sequence, &lease);
    PutId(token, &lease);
    Append(lease);
  }

  void Ack(Id token, optional<uint64_t> receipt_time = nullopt) {
    string ack = RecordValue(Record::kAck);
    Put<uint16_t>(1, &ack);
    PutId(token, &ack);
    if (receipt_time)
      Put(*receipt_time, &ack);
    Append(ack);
  }

  void Nack(Id token, uint64_t now, NackKind kind = NackKind::kBackoff, uint32_t delay = 0) {
    string nack = RecordValue(Record::kNack);
    Put(now, &nack);
    Put(static_cast<uint8_t>(kind), &nack);
    Put(delay, &nack);
    Put<uint16_t>(1, &nack);
    PutId(token, &nack);
    Append(nack);
  }

  void Expire(Id token, uint64_t now) {
    string expire = RecordValue(Record::kExpire);
    Put(now, &expire);
    Put<uint16_t>(1, &expire);
    PutId(token, &expire);
    Append(expire);
  }

  void Retry(const RetryPolicy& policy) {
    auto value = RecordValue(Record::kRetryPolicy);
    policy.Encode(&value);
    Append(value);
  }

  // Applies everything appended so far and expects the given status.
  absl::Status Catch(QueueState* state) {
    return state->Apply(*log_, log_->End().end_offset);
  }

  void Enable(ReceiptPolicy policy) {
    auto value = RecordValue(Record::kReceiptPolicy);
    policy.Encode(&value);
    Append(value);
  }

  void Prune(uint64_t until, int64_t wall = 100, int32_t epoch = 1) {
    auto value = RecordValue(Record::kPruneReceipts);
    Put(until, &value);
    Append(value, wall, epoch);
  }

  void Trim(int64_t cut) {
    string trim = RecordValue(Record::kTrimPrefix);
    Put<uint64_t>(cut, &trim);
    Append(trim);
  }

  const QueuePolicy policy_{{Id{42}, 0}, 400, 8, 1 << 20};
  filesystem::path dir_;
  unique_ptr<raft::PartitionLog> log_;
};

TEST_F(QueueStateTest, ReadyAndLeasedBodiesPinTheSegment) {
  Enqueue(Id{1}, 'a');
  Enqueue(Id{2}, 'b');
  QueueState state(policy_);
  ASSERT_TRUE(state.Apply(*log_, 3).ok());
  EXPECT_EQ(state.ProtectedOffset(), 1);
  EXPECT_EQ(log_->ClosedSegmentCut(state.ProtectedOffset()), (raft::LogPosition{1, 1}));
  Lease(Id{9});
  ASSERT_TRUE(state.Apply(*log_, 4).ok());
  EXPECT_EQ(state.ProtectedOffset(), 1);
  EXPECT_EQ(log_->ClosedSegmentCut(state.ProtectedOffset()), (raft::LogPosition{1, 1}));
  Trim(2);
  EXPECT_TRUE(absl::IsDataLoss(state.Apply(*log_, 5)));
}

TEST_F(QueueStateTest, HistoricalSnapshotReplaysAckBeforeOpeningTheQueue) {
  Id old_id{1}, new_id{2}, token{9};
  Enqueue(old_id, 'a');
  Lease(token);
  Enqueue(new_id, 'b');
  Ack(token);
  Trim(3);
  constexpr raft::LogPosition cut{1, 3};
  constexpr int64_t recovery_end = 6;

  QueueState image(policy_);
  ASSERT_TRUE(image.Apply(*log_, cut.end_offset).ok());
  ASSERT_EQ(image.leased.at(token), 1);
  raft::MembershipHistory membership;
  ASSERT_TRUE(membership.Update(*log_).ok());
  auto before = log_->StorageBytes().value();
  auto written =
      WriteQueueSnapshot(image, recovery_end, recovery_end, "cluster", membership, log_.get());
  ASSERT_TRUE(written.ok()) << written;
  EXPECT_TRUE(absl::IsDataLoss(ReadQueueSnapshot(*log_, cut, policy_, "other").status()));

  // The immutable snapshot alone does not advance the durable start.
  Reopen();
  ASSERT_EQ(log_->StartOffset(), 0);
  ASSERT_TRUE(log_->DeleteBeforeSnapshot(cut, recovery_end).ok());
  Reopen();
  ASSERT_EQ(log_->StartOffset(), cut.end_offset);
  EXPECT_LT(log_->StorageBytes().value(), before);
  auto restored = ReadQueueSnapshot(*log_, cut, policy_, "cluster");
  ASSERT_TRUE(restored.ok()) << restored.status();
  EXPECT_FALSE(restored->Recovered());
  EXPECT_EQ(restored->leased.at(token), 1);
  ASSERT_TRUE(restored->Apply(*log_, recovery_end - 1).ok());
  EXPECT_FALSE(restored->Recovered());
  EXPECT_FALSE(restored->messages.contains(1));
  ASSERT_TRUE(restored->Apply(*log_, recovery_end).ok());
  EXPECT_TRUE(restored->Recovered());
  EXPECT_EQ(restored->ready, set<uint64_t>{2});
  EXPECT_EQ(restored->next_sequence, 3);
  EXPECT_TRUE(restored->acknowledged.contains(token));
  EXPECT_EQ(restored->enqueues.at(old_id).first, 1);
  EXPECT_EQ(restored->enqueues.at(new_id).first, 2);
  EXPECT_EQ(restored->ProtectedOffset(), 3);
}

TEST_F(QueueStateTest, PartitionLayoutAndRoutedReceiptSurviveHistoricalSnapshot) {
  const PartitionLayout layout{0, 4, "work.*=bucket.{{partition(4,1)}}.{{wildcard(1)}}", 8};
  auto binding = RecordValue(Record::kPartitionLayout);
  layout.Encode(&binding);
  Append(binding);
  Request enqueue{};
  enqueue.request_id = Id{7};
  enqueue.slot = 123;
  enqueue.subject = "bucket.0.a";
  enqueue.messages.emplace_back("body");
  Append(EncodeEnqueue(enqueue));
  const raft::LogPosition cut{1, 3};
  Lease(Id{9});
  Ack(Id{9});
  Trim(3);

  QueueState image(policy_);
  ASSERT_TRUE(image.Apply(*log_, cut.end_offset).ok());
  raft::MembershipHistory membership;
  ASSERT_TRUE(membership.Update(*log_).ok());
  ASSERT_TRUE(WriteQueueSnapshot(image, 6, 6, "cluster", membership, log_.get()).ok());
  auto restored = ReadQueueSnapshot(*log_, cut, policy_, "cluster");
  ASSERT_TRUE(restored.ok()) << restored.status();
  EXPECT_EQ(restored->layout, layout);
  ASSERT_EQ(restored->messages.at(1).slot, enqueue.slot);
  EXPECT_EQ(restored->messages.at(1).subject_length, enqueue.subject.size());
  EXPECT_EQ(restored->enqueues.at(enqueue.request_id).slot, enqueue.slot);
  ASSERT_TRUE(restored->Apply(*log_, 6).ok());
  EXPECT_EQ(restored->enqueues.at(enqueue.request_id).digest, Digest(EncodeEnqueue(enqueue)));
  enqueue.slot = 9999;
  enqueue.request_id = Id{8};
  Append(EncodeEnqueue(enqueue));
  EXPECT_TRUE(absl::IsDataLoss(restored->Apply(*log_, 7)));
}

TEST_F(QueueStateTest, ReceiptQuotaReservesAckAndPrunesOnlyCommittedTime) {
  const Id a{1}, b{2}, token{9};
  Enable({100, 200, 2, 2});
  Enqueue(a, 'a', 3);
  Enqueue(b, 'b', 4);
  QueueState state(policy_);
  ASSERT_TRUE(state.Apply(*log_, 4).ok());
  EXPECT_FALSE(state.CanReserveReceipts(1));
  EXPECT_EQ(state.enqueues.at(a).digest, Digest(EnqueueValue(a, 'a')));
  Lease(token);
  Ack(token, 5);
  Prune(102, 1500000000000);
  ASSERT_TRUE(state.Apply(*log_, 7).ok());
  EXPECT_FALSE(state.CanReserveReceipts(1));
  EXPECT_EQ(state.NextReceiptExpiry(), 103);
  EXPECT_EQ(state.acknowledged.at(token), 5);

  // The old term appended an expiration at the exact boundary but did not commit it.
  Prune(103, 1);
  Reopen();
  QueueState recovered(policy_);
  ASSERT_TRUE(recovered.Apply(*log_, 7).ok());
  EXPECT_TRUE(recovered.enqueues.contains(a));
  EXPECT_EQ(recovered.receipt_time, 102);
  ASSERT_TRUE(log_->TruncateTo(7, 7).ok());
  Prune(103, 0, 2);
  ASSERT_TRUE(recovered.Apply(*log_, 8).ok());
  EXPECT_FALSE(recovered.enqueues.contains(a));
  EXPECT_TRUE(recovered.enqueues.contains(b));
  EXPECT_FALSE(recovered.CanReserveReceipts(1));

  Prune(205, 0, 2);
  ASSERT_TRUE(recovered.Apply(*log_, 9).ok());
  EXPECT_TRUE(recovered.CanReserveReceipts(1));
  EXPECT_FALSE(recovered.acknowledged.contains(token));
  EXPECT_TRUE(recovered.messages.contains(2));
  auto value = EnqueueValue(a, 'c');
  Put<uint64_t>(206, &value);
  Append(value, 0, 2);
  ASSERT_TRUE(recovered.Apply(*log_, 10).ok());
  EXPECT_EQ(recovered.enqueues.at(a).first, 3);
}

TEST_F(QueueStateTest, LegacyAndWindowedSnapshotsReplayReceiptExpiry) {
  const Id old_id{1}, new_id{2}, old_token{9}, new_token{10};
  Enqueue(old_id, 'a');
  Lease(old_token);
  Ack(old_token);
  Trim(4);
  Enable({100, 100, 3, 3});
  Enqueue(new_id, 'b', 20);
  Lease(new_token, 2);
  Ack(new_token, 21);
  Prune(100);
  Trim(9);

  raft::MembershipHistory membership;
  ASSERT_TRUE(membership.Update(*log_).ok());
  const raft::LogPosition legacy_cut{1, 4}, window_cut{1, 9};
  QueueState image(policy_);
  ASSERT_TRUE(image.Apply(*log_, legacy_cut.end_offset).ok());
  ASSERT_FALSE(image.receipt_policy);
  ASSERT_TRUE(WriteQueueSnapshot(image, 5, 11, "cluster", membership, log_.get()).ok());
  ASSERT_TRUE(log_->DeleteBeforeSnapshot(legacy_cut, 11).ok());
  Reopen();
  auto from_legacy = ReadQueueSnapshot(*log_, legacy_cut, policy_, "cluster");
  ASSERT_TRUE(from_legacy.ok()) << from_legacy.status();
  EXPECT_EQ(from_legacy->enqueues.at(old_id).recorded_at, 0);
  EXPECT_EQ(from_legacy->acknowledged.at(old_token), 0);
  ASSERT_TRUE(from_legacy->Apply(*log_, window_cut.end_offset).ok());
  EXPECT_EQ(from_legacy->NextReceiptExpiry(), 100);
  EXPECT_EQ(from_legacy->enqueues.at(new_id).recorded_at, 20);
  EXPECT_EQ(from_legacy->enqueues.at(old_id).digest, Digest(EnqueueValue(old_id, 'a')));
  ASSERT_TRUE(WriteQueueSnapshot(*from_legacy, 11, 11, "cluster", membership, log_.get()).ok());
  ASSERT_TRUE(log_->DeleteBeforeSnapshot(window_cut, 11).ok());
  Reopen();
  auto restored = ReadQueueSnapshot(*log_, window_cut, policy_, "cluster");
  ASSERT_TRUE(restored.ok()) << restored.status();
  EXPECT_EQ(restored->receipt_policy, (ReceiptPolicy{100, 100, 3, 3}));
  EXPECT_EQ(restored->receipt_time, 21);
  EXPECT_EQ(restored->acknowledged.at(old_token), 0);
  ASSERT_TRUE(restored->Apply(*log_, 11).ok());
  EXPECT_TRUE(restored->Recovered());
  EXPECT_FALSE(restored->enqueues.contains(old_id));
  EXPECT_FALSE(restored->acknowledged.contains(old_token));
  EXPECT_EQ(restored->enqueues.at(new_id).first, 2);
  EXPECT_EQ(restored->acknowledged.at(new_token), 21);
  EXPECT_EQ(restored->NextReceiptExpiry(), 120);
}

TEST(ReceiptClockTest, NewTermStartsAtCommittedTime) {
  using namespace chrono;
  ReceiptClock clock;
  ReceiptClock::TimePoint start{};
  EXPECT_EQ(clock.Observe(1, 10, start), 10);
  EXPECT_EQ(clock.Observe(1, 10, start + milliseconds(75)), 85);
  EXPECT_EQ(clock.Observe(2, 40, start + hours(20)), 40);
  EXPECT_EQ(clock.Observe(2, 40, start + hours(20) + milliseconds(20)), 60);
  EXPECT_EQ(clock.Observe(2, 65, start + hours(20) + milliseconds(21)), 65);
}

TEST_F(QueueStateTest, BatchAppliesRecordsInPlanOrder) {
  const Id a{1}, b{2}, token{9};
  string lease = RecordValue(Record::kLease);
  Put<uint64_t>(500, &lease);
  Put<uint16_t>(1, &lease);
  Put<uint64_t>(1, &lease);
  PutId(token, &lease);
  string ack = RecordValue(Record::kAck);
  Put<uint16_t>(1, &ack);
  PutId(token, &ack);

  // One batch carries a Lease, a later ACK of that lease and a new enqueue.
  log_.reset();
  filesystem::remove_all(dir_);
  Reopen();
  const vector<string> first{QueueState(policy_).Initialization(), EnqueueValue(a, 'a')};
  ASSERT_TRUE(log_->Append(raft::MakeDataBatch(0, 1, 100, first).value(), 1).ok());
  const vector<string> batch{lease, ack, EnqueueValue(b, 'b')};
  ASSERT_TRUE(log_->Append(raft::MakeDataBatch(2, 1, 100, batch).value(), 1).ok());
  QueueState state(policy_);
  ASSERT_TRUE(state.Apply(*log_, 5).ok());
  EXPECT_EQ(state.applied, 5);
  EXPECT_FALSE(state.messages.contains(1));
  EXPECT_TRUE(state.acknowledged.contains(token));
  EXPECT_EQ(state.enqueues.at(b).first, 2);
  EXPECT_EQ(state.ready, (set<uint64_t>{2}));
  const auto& message = state.messages.at(2);
  auto read = log_->Read(message.offset, 5, 0);
  ASSERT_TRUE(read.ok());
  EXPECT_EQ(read->substr(message.body_offset, message.length), string(480, 'b'));
}

TEST_F(QueueStateTest, ReceiptReservationCountsPlannedRecords) {
  Enable({100, 200, 3, 3});
  Enqueue(Id{1}, 'a', 3);
  QueueState state(policy_);
  ASSERT_TRUE(state.Apply(*log_, 3).ok());
  EXPECT_TRUE(state.CanReserveReceipts(1));
  EXPECT_TRUE(state.CanReserveReceipts(1, 1, 1));
  EXPECT_FALSE(state.CanReserveReceipts(1, 2, 2));
  EXPECT_FALSE(state.CanReserveReceipts(2, 1, 1));
}

TEST_F(QueueStateTest, LeaseClockResumesFromCommittedRecords) {
  const Id token{9};
  Enqueue(Id{1}, 'a');
  Lease(token);  // Expires at 500 with the 400 ms lease, so it was issued at 100.
  QueueState state(policy_);
  ASSERT_TRUE(state.Apply(*log_, 3).ok());
  EXPECT_EQ(state.lease_time, 100);

  // A new term resumes at the committed lease time, not at the new leader's wall clock.
  ReceiptClock clock;
  ReceiptClock::TimePoint start{};
  EXPECT_EQ(clock.Observe(2, state.lease_time, start), 100);
  EXPECT_EQ(clock.Observe(2, state.lease_time, start + chrono::milliseconds(399)), 499);

  string expire = RecordValue(Record::kExpire);
  Put<uint64_t>(499, &expire);
  Put<uint16_t>(1, &expire);
  PutId(token, &expire);
  Append(expire);
  EXPECT_TRUE(absl::IsDataLoss(state.Apply(*log_, 4)));
  ASSERT_TRUE(log_->TruncateTo(3, 3).ok());
  expire = RecordValue(Record::kExpire);
  Put<uint64_t>(500, &expire);
  Put<uint16_t>(1, &expire);
  PutId(token, &expire);
  Append(expire);
  QueueState replayed(policy_);
  ASSERT_TRUE(replayed.Apply(*log_, 4).ok());
  EXPECT_EQ(replayed.lease_time, 500);
  EXPECT_EQ(replayed.ready, (set<uint64_t>{1}));
}

TEST_F(QueueStateTest, SnapshotBuildsOffOwnerAndPublishesOnInstall) {
  Enqueue(Id{1}, 'a');
  Enqueue(Id{2}, 'b');
  Trim(1);
  raft::MembershipHistory membership;
  ASSERT_TRUE(membership.Update(*log_).ok());
  QueueState image(policy_);
  ASSERT_TRUE(image.Apply(*log_, 3).ok());

  // A build that is dropped before installation removes its temporary file.
  auto dropped = BeginQueueSnapshot(image, 4, 4, membership, *log_);
  ASSERT_TRUE(dropped.ok()) << dropped.status();
  ASSERT_TRUE(BuildQueueSnapshot(image, "cluster", &*dropped, *log_).ok());
  dropped->writer.reset();
  for (const auto& entry : filesystem::directory_iterator(dir_))
    EXPECT_FALSE(entry.path().string().ends_with(".part")) << entry.path();

  auto pending = BeginQueueSnapshot(image, 4, 4, membership, *log_);
  ASSERT_TRUE(pending.ok()) << pending.status();
  ASSERT_TRUE(BuildQueueSnapshot(image, "cluster", &*pending, *log_).ok());

  // The built file is synced but not named until the owner installs it.
  EXPECT_FALSE(log_->SnapshotAtOrBefore(3).has_value());
  EXPECT_TRUE(absl::IsNotFound(log_->ReadSnapshot({1, 3}, 0, 1).status()));
  ASSERT_TRUE(log_->InstallSnapshot(pending->writer.get(), 4).ok());
  ASSERT_EQ(log_->SnapshotAtOrBefore(3), (raft::LogPosition{1, 3}));
  auto restored = ReadQueueSnapshot(*log_, {1, 3}, policy_, "cluster");
  ASSERT_TRUE(restored.ok()) << restored.status();
  EXPECT_EQ(restored->ready, (set<uint64_t>{1, 2}));
}

TEST_F(QueueStateTest, FirstSettlementWinsAndLaterRecordsAreInvalid) {
  const Id token{9};
  Retry({3, {}, 1000, 4});
  Enqueue(Id{1}, 'a');
  Lease(token);
  Ack(token);
  QueueState state(policy_);
  ASSERT_TRUE(Catch(&state).ok());
  EXPECT_TRUE(state.acknowledged.contains(token));
  EXPECT_TRUE(state.messages.empty());

  // A NACK or Expire after the ACK no longer matches a lease. The planner answers such
  // requests from the applied state and never appends them.
  for (int order = 0; order < 2; ++order) {
    QueueState replay(policy_);
    ASSERT_TRUE(Catch(&replay).ok());
    if (order == 0)
      Nack(token, 300);
    else
      Expire(token, 600);
    EXPECT_TRUE(absl::IsDataLoss(Catch(&replay)));
    ASSERT_TRUE(log_->TruncateTo(5, 5).ok());
  }

  // NACK first: the message returns to Ready with a new attempt, the old token is gone.
  const Id second{10};
  Enqueue(Id{2}, 'b');
  Lease(second, 2);
  Nack(second, 300);
  ASSERT_TRUE(Catch(&state).ok());
  EXPECT_FALSE(state.leased.contains(second));
  EXPECT_EQ(state.ready, (set<uint64_t>{2}));
  EXPECT_EQ(state.messages.at(2).attempt, 1);
  Ack(second);
  EXPECT_TRUE(absl::IsDataLoss(Catch(&state)));
}

TEST_F(QueueStateTest, AttemptLimitMovesMessagesToFailedWithReason) {
  Retry({2, {}, 1000, 4});
  Enqueue(Id{1}, 'a');
  Enqueue(Id{2}, 'b');
  Lease(Id{11}, 1);
  Nack(Id{11}, 100);
  Lease(Id{12}, 1, 600);
  Nack(Id{12}, 200);
  Lease(Id{21}, 2, 700);
  Expire(Id{21}, 700);
  Lease(Id{22}, 2, 1200);
  Expire(Id{22}, 1200);
  QueueState state(policy_);
  ASSERT_TRUE(Catch(&state).ok());
  EXPECT_TRUE(state.messages.empty());
  ASSERT_EQ(state.failed.size(), 2);
  EXPECT_EQ(state.failed.at(1).sequence, 1);
  EXPECT_EQ(state.failed.at(1).reason, FailReason::kNack);
  EXPECT_EQ(state.failed.at(1).message.attempt, 2);
  EXPECT_EQ(state.failed.at(2).sequence, 2);
  EXPECT_EQ(state.failed.at(2).reason, FailReason::kExpired);
  EXPECT_EQ(state.ProtectedOffset(), state.failed.at(1).message.offset);

  // Terminate skips the remaining attempts.
  Enqueue(Id{3}, 'c');
  Lease(Id{31}, 3, 1300);
  Nack(Id{31}, 900, NackKind::kTerminate);
  ASSERT_TRUE(Catch(&state).ok());
  EXPECT_EQ(state.failed.at(3).reason, FailReason::kTerminated);
  EXPECT_EQ(state.failed.at(3).message.attempt, 1);
}

TEST_F(QueueStateTest, LegacyLimitDropsMessagesWithoutRetryPolicy) {
  Enqueue(Id{1}, 'a');
  for (uint64_t i = 0; i < kMaxAttempts; ++i) {
    Lease(Id{uint8_t(10 + i)}, 1, 500 * (i + 1));
    Expire(Id{uint8_t(10 + i)}, 500 * (i + 1));
  }
  QueueState state(policy_);
  ASSERT_TRUE(Catch(&state).ok());
  EXPECT_TRUE(state.messages.empty());
  EXPECT_TRUE(state.failed.empty());
  EXPECT_FALSE(state.retry_configured);
}

TEST_F(QueueStateTest, RedeliveryDelayUsesTheLeaseClock) {
  Retry({5, {100, 1000}, 0, 0});
  Enqueue(Id{1}, 'a');
  Lease(Id{11}, 1, 500);
  Nack(Id{11}, 150);
  QueueState state(policy_);
  ASSERT_TRUE(Catch(&state).ok());
  EXPECT_TRUE(state.ready.empty());
  EXPECT_EQ(state.delayed, (set<pair<uint64_t, uint64_t>>{{250, 1}}));
  EXPECT_EQ(state.ReadyCount(), 1);

  // A lease issued before the message is due is invalid. Lease expiry 600 means issue at 200.
  Lease(Id{12}, 1, 600);
  EXPECT_TRUE(absl::IsDataLoss(Catch(&state)));
  ASSERT_TRUE(log_->TruncateTo(5, 5).ok());
  QueueState replay(policy_);
  ASSERT_TRUE(Catch(&replay).ok());
  Lease(Id{12}, 1, 650);
  ASSERT_TRUE(Catch(&replay).ok());
  EXPECT_TRUE(replay.delayed.empty());
  EXPECT_EQ(replay.messages.at(1).attempt, 2);

  // The second step repeats for later attempts. An explicit NACK delay overrides it.
  Expire(Id{12}, 650);
  ASSERT_TRUE(Catch(&replay).ok());
  EXPECT_EQ(replay.messages.at(1).available_at, 1650);
  Lease(Id{13}, 1, 2100);
  Nack(Id{13}, 1700, NackKind::kDelay, 30);
  ASSERT_TRUE(Catch(&replay).ok());
  EXPECT_EQ(replay.messages.at(1).available_at, 1730);
}

TEST_F(QueueStateTest, TouchExtendsTheCurrentLeaseOnly) {
  const Id token{9};
  Enqueue(Id{1}, 'a');
  Lease(token);
  string touch = RecordValue(Record::kTouch);
  Put<uint64_t>(800, &touch);
  Put<uint16_t>(1, &touch);
  PutId(token, &touch);
  Append(touch);
  QueueState state(policy_);
  ASSERT_TRUE(Catch(&state).ok());
  EXPECT_EQ(state.messages.at(1).expires_at, 800);
  EXPECT_EQ(state.messages.at(1).attempt, 1);
  EXPECT_EQ(state.lease_time, 400);
  Expire(token, 700);
  EXPECT_TRUE(absl::IsDataLoss(Catch(&state)));
}

TEST_F(QueueStateTest, FailedAndDelayedSurviveSnapshotAndPruneUnpinsTheLog) {
  Retry({1, {300}, 500, 2});
  Enqueue(Id{1}, 'a');
  Enqueue(Id{2}, 'b');
  Enqueue(Id{3}, 'c');
  Lease(Id{11}, 1, 500);
  Nack(Id{11}, 120);
  Lease(Id{12}, 2, 600);
  Expire(Id{12}, 600);
  QueueState state(policy_);
  ASSERT_TRUE(Catch(&state).ok());
  ASSERT_EQ(state.failed.size(), 2);
  EXPECT_EQ(state.NextFailedExpiry(), 620);

  raft::MembershipHistory membership;
  ASSERT_TRUE(membership.Update(*log_).ok());
  const raft::LogPosition cut{1, log_->End().end_offset};
  Trim(1);
  ASSERT_TRUE(Catch(&state).ok());
  QueueState image(policy_);
  ASSERT_TRUE(image.Apply(*log_, cut.end_offset).ok());
  const auto end = log_->End().end_offset;
  ASSERT_TRUE(WriteQueueSnapshot(image, end, end, "cluster", membership, log_.get()).ok());
  auto restored = ReadQueueSnapshot(*log_, cut, policy_, "cluster");
  ASSERT_TRUE(restored.ok()) << restored.status();
  EXPECT_EQ(restored->retry, image.retry);
  EXPECT_TRUE(restored->retry_configured);
  EXPECT_EQ(restored->lease_time, image.lease_time);
  EXPECT_EQ(restored->next_failed, 3);
  ASSERT_EQ(restored->failed.size(), 2);
  EXPECT_EQ(restored->failed.at(1).reason, FailReason::kNack);
  EXPECT_EQ(restored->failed.at(2).reason, FailReason::kExpired);
  EXPECT_EQ(restored->ready, (set<uint64_t>{3}));
  EXPECT_EQ(restored->ProtectedOffset(), state.failed.at(1).message.offset);

  // Failed bodies pin the log until the retention time passes.
  string prune = RecordValue(Record::kPruneFailed);
  Put<uint64_t>(700, &prune);
  Append(prune);
  ASSERT_TRUE(Catch(&state).ok());
  ASSERT_EQ(state.failed.size(), 1);
  EXPECT_EQ(state.FailedStart(), 2);
  prune = RecordValue(Record::kPruneFailed);
  Put<uint64_t>(1100, &prune);
  Append(prune);
  ASSERT_TRUE(Catch(&state).ok());
  EXPECT_TRUE(state.failed.empty());
  EXPECT_EQ(state.FailedStart(), 3);
  EXPECT_EQ(state.ProtectedOffset(), state.messages.at(3).offset);
}

TEST_F(QueueStateTest, SnapshotRestoresTargetFenceBucketAndCutoverGeneration) {
  PartitionLayout layout{0, 2, "orders.*=work.{{partition(4,1)}}.{{wildcard(1)}}", 8, true};
  layout.tags.prefix = "bull";
  auto record = RecordValue(Record::kPartitionLayout);
  layout.Encode(&record);
  Append(record);
  SlotMove move{Id{9}, 13907, 1, 0, 1};
  Append(MoveRecord(MovePhase::kStart, move));
  auto install = MoveRecord(MovePhase::kInstalled, move);
  Put<uint32_t>(0, &install);
  install.append(32, '\0');
  Append(install);
  Append(MoveRecord(MovePhase::kCutover, move));
  Append(MoveRecord(MovePhase::kActivate, move));
  Request request{};
  request.request_id = Id{2};
  request.subject = "work.0.a";
  request.slot = move.slot;
  request.messages = {"payload"};
  auto enqueue = RecordValue(Record::kAssignedEnqueue);
  Put<uint64_t>(2, &enqueue);
  enqueue += EncodeEnqueue(request);
  Append(enqueue);
  const raft::LogPosition cut{1, log_->End().end_offset};
  QueueState image(policy_);
  ASSERT_TRUE(Catch(&image).ok());
  Append(MoveRecord(MovePhase::kConfirm, move));
  Append(MoveRecord(MovePhase::kUnfence, move));
  Lease(Id{3});
  Ack(Id{3});
  Trim(cut.end_offset);
  const auto end = log_->End().end_offset;
  raft::MembershipHistory membership;
  ASSERT_TRUE(membership.Update(*log_).ok());
  ASSERT_TRUE(WriteQueueSnapshot(image, end, end, "cluster", membership, log_.get()).ok());
  auto restored = ReadQueueSnapshot(*log_, cut, policy_, "cluster");
  ASSERT_TRUE(restored.ok()) << restored.status();
  ASSERT_EQ(restored->layout, layout);
  EXPECT_TRUE(restored->moves.Fenced(move.slot));
  EXPECT_EQ(restored->moves.Owner(layout, move.slot).generation, 2);
  EXPECT_EQ(restored->messages.at(1).bucket, 0);
  EXPECT_EQ(restored->LeaseLimit(), layout.InitialCredits(0));
  ASSERT_TRUE(restored->Apply(*log_, end).ok());
  EXPECT_TRUE(restored->Recovered());
  EXPECT_FALSE(restored->moves.Fenced(move.slot));
  EXPECT_TRUE(restored->messages.empty());
}

TEST(SlotMoveTest, RestoreFrozenImageAndResumePartialImport) {
  const PartitionLayout layout{0, 2, "", 8};
  QueueState source({{Id{42}, 0}, 400, 8, 1 << 20});
  QueueState target({{Id{42}, 1}, 400, 8, 1 << 20});
  ASSERT_TRUE(source.BindLayout(layout));
  ASSERT_TRUE(target.BindLayout(layout));
  const SlotMove move{Id{1}, 42, 0, 1, 1};
  source.receipt_policy = ReceiptPolicy{100, 100, 1000, 1000};
  for (uint16_t i = 0; i < 1000; ++i) {
    Id id{uint8_t(i >> 8), uint8_t(i)};
    source.enqueues.emplace(id, Receipt{uint64_t(i) + 1, 1, Digest("body"), move.slot, i});
  }
  auto apply = [&](QueueState* state, MovePhase phase, string_view body = {}) {
    Reader reader(body);
    if (!state->moves.Apply(phase, move, &reader, state) || !reader.remaining().empty())
      return false;
    ++state->moves.revision;
    return true;
  };
  auto restore = [&](QueueState* state) {
    string snapshot;
    state->moves.Encode(&snapshot);
    SlotMoves restored;
    Reader reader(snapshot);
    ASSERT_TRUE(restored.Decode(&reader, layout, state->policy.resource.partition));
    ASSERT_TRUE(reader.remaining().empty());
    state->moves = std::move(restored);
  };
  ASSERT_TRUE(apply(&source, MovePhase::kStart));
  ASSERT_TRUE(apply(&source, MovePhase::kFreeze));
  restore(&source);
  EXPECT_TRUE(source.moves.Frozen(move.slot));
  auto image = source.moves.local.at(move.slot).image;
  ASSERT_TRUE(image);
  ASSERT_GT(image->pages.size(), 1);
  for (uint32_t i = 0; i < image->pages.size(); ++i) {
    string page;
    Put(i, &page);
    PutBlob(image->pages[i], &page);
    ASSERT_TRUE(apply(&target, MovePhase::kPage, page));
    restore(&target);
    EXPECT_TRUE(target.moves.Fenced(move.slot));
    EXPECT_FALSE(apply(&target, MovePhase::kPage, page));
  }
  string install;
  Put<uint32_t>(image->pages.size(), &install);
  install.append(reinterpret_cast<const char*>(image->digest.data()), image->digest.size());
  string damaged = install;
  damaged.back() ^= 1;
  EXPECT_FALSE(apply(&target, MovePhase::kInstalled, damaged));
  ASSERT_TRUE(apply(&target, MovePhase::kInstalled, install));
  ASSERT_TRUE(apply(&source, MovePhase::kCutover));
  ASSERT_TRUE(apply(&target, MovePhase::kActivate));
  restore(&target);
  EXPECT_EQ(target.moves.receipt_count, 1000);
  EXPECT_TRUE(target.moves.Fenced(move.slot));
  const auto& receipt = target.moves.receipts.at(move.slot).at(Id{0, 8});
  EXPECT_EQ(receipt.first, 9);
  EXPECT_EQ(receipt.expiry, 108);
  ASSERT_TRUE(apply(&source, MovePhase::kDrained));
  ASSERT_TRUE(apply(&source, MovePhase::kConfirm));
  ASSERT_TRUE(apply(&target, MovePhase::kUnfence));
  ASSERT_TRUE(apply(&source, MovePhase::kRelease));
  ASSERT_TRUE(apply(&source, MovePhase::kDone));
  restore(&source);
  EXPECT_EQ(source.moves.Owner(layout, move.slot).generation, 2);
  EXPECT_FALSE(source.moves.active);
  EXPECT_FALSE(target.moves.Fenced(move.slot));
  EXPECT_TRUE(source.enqueues.empty());
  EXPECT_EQ(source.moves.exported_expiries.size(), 1000);
}

TEST_F(QueueStateTest, RetryPolicyFitsTheDiskBudget) {
  EXPECT_FALSE((RetryPolicy{0, {}, 0, 0}).Valid());
  EXPECT_FALSE((RetryPolicy{5, {}, 100, 0}).Valid());
  EXPECT_FALSE((RetryPolicy{5, {kMaxRetryDelayMs + 1}, 0, 0}).Valid());
  EXPECT_TRUE(FitsSnapshotBudget(nullopt, {5, {}, 1000, 100}, policy_.max_log_bytes));
  EXPECT_FALSE(FitsSnapshotBudget(nullopt, {5, {}, 1000, 100000}, policy_.max_log_bytes));
  Retry({5, {}, 1000, 100000});
  QueueState state(policy_);
  EXPECT_TRUE(absl::IsDataLoss(Catch(&state)));
}

}  // namespace
}  // namespace dfly::stream
