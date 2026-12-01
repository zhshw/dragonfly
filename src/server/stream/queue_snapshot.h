// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include "server/cluster/raft/log/snapshot_file.h"
#include "server/stream/queue_state.h"

namespace dfly::cluster::raft {
class MembershipHistory;
}

namespace dfly::stream {

absl::StatusOr<QueueState> ReadQueueSnapshot(const cluster::raft::PartitionLog& log,
                                             cluster::raft::LogPosition cut, QueuePolicy policy,
                                             std::string_view cluster_id);
absl::Status ValidateQueueSnapshot(const cluster::raft::SnapshotWriter& writer, QueuePolicy policy,
                                   std::string_view cluster_id);
// A snapshot is planned on the group owner, built and synced on a background thread, then
// published on the owner with InstallSnapshot. Only the plan reads mutable log state.
struct PendingQueueSnapshot {
  cluster::raft::LogPosition cut;
  int64_t timestamp_ms;
  std::string header;
  uint64_t used;
  int64_t resume_at;
  std::unique_ptr<cluster::raft::SnapshotWriter> writer = {};
};

absl::StatusOr<PendingQueueSnapshot> BeginQueueSnapshot(
    const QueueState& image, int64_t resume_at, int64_t hw,
    const cluster::raft::MembershipHistory& membership, const cluster::raft::PartitionLog& log);

// Encodes, writes, validates and syncs the image. Safe to call off the owner: it only reads
// the image, which the caller keeps unchanged, and creates a temporary file.
absl::Status BuildQueueSnapshot(const QueueState& image, std::string_view cluster_id,
                                PendingQueueSnapshot* pending,
                                const cluster::raft::PartitionLog& log);

absl::Status WriteQueueSnapshot(const QueueState& image, int64_t resume_at, int64_t hw,
                                std::string_view cluster_id,
                                const cluster::raft::MembershipHistory& membership,
                                cluster::raft::PartitionLog* log);

}  // namespace dfly::stream
