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
absl::Status WriteQueueSnapshot(const QueueState& image, int64_t resume_at, int64_t hw,
                                std::string_view cluster_id,
                                const cluster::raft::MembershipHistory& membership,
                                cluster::raft::PartitionLog* log);

}  // namespace dfly::stream
