// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <algorithm>
#include <atomic>
#include <optional>

#include "server/cluster/raft/quorum/election.h"

namespace dfly::cluster::raft {

// One confirmation frontier per admitted leader epoch. The group owner is the only writer;
// clients may observe progress from another thread. No request, waiter or protocol is owned here.
class ProposalProgress {
 public:
  explicit ProposalProgress(int32_t epoch) : epoch_(epoch) {
  }

  int32_t epoch() const {
    return epoch_;
  }

  bool Accepts(LogPosition position) const {
    return position.epoch == epoch_ && position.end_offset >= 0;
  }

  bool Covers(LogPosition position) const {
    return Accepts(position) && position.end_offset <= CompletedThrough();
  }

  int64_t CompletedThrough() const {
    return completed_through_.load(std::memory_order_acquire);
  }

  // Returns the previous frontier only when it advances. confirmed is the log's configured
  // acknowledgement position (durable in flush mode, written in memory mode).
  std::optional<int64_t> Advance(int32_t leader_epoch, int64_t confirmed,
                                 std::optional<int64_t> committed, int64_t applied) {
    if (leader_epoch != epoch_ || !committed)
      return std::nullopt;
    const auto next = std::min({confirmed, *committed, applied});
    const auto previous = completed_through_.load(std::memory_order_relaxed);
    if (next <= previous)
      return std::nullopt;
    completed_through_.store(next, std::memory_order_release);
    return previous;
  }

 private:
  const int32_t epoch_;
  std::atomic<int64_t> completed_through_{-1};
};

}  // namespace dfly::cluster::raft
