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

  void Append(string_view value) {
    auto batch = raft::MakeSingleRecordBatch(log_->End().end_offset, 1, 100, array{value});
    ASSERT_TRUE(batch.ok()) << batch.status();
    ASSERT_TRUE(log_->Append(*batch, 1).ok());
  }

  void Enqueue(Id id, char fill) {
    Request request{};
    request.request_id = id;
    request.messages.emplace_back(480, fill);
    Append(EncodeEnqueue(request));
  }

  void Lease(Id token) {
    string lease = RecordValue(Record::kLease);
    Put<uint64_t>(500, &lease);
    Put<uint16_t>(1, &lease);
    Put<uint64_t>(1, &lease);
    PutId(token, &lease);
    Append(lease);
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
  string ack = RecordValue(Record::kAck);
  Put<uint16_t>(1, &ack);
  PutId(token, &ack);
  Append(ack);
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

}  // namespace
}  // namespace dfly::stream
