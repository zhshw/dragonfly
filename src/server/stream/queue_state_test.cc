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

  void Lease(Id token, uint64_t sequence = 1) {
    string lease = RecordValue(Record::kLease);
    Put<uint64_t>(500, &lease);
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

}  // namespace
}  // namespace dfly::stream
