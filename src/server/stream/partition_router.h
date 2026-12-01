// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <array>
#include <functional>
#include <memory>

#include "server/cluster/raft/config/quorum_config.h"
#include "server/stream/listener.h"
#include "server/stream/slot_move_driver.h"

namespace util::fb2 {
class ProactorBase;
class EventCount;
}  // namespace util::fb2

namespace dfly::stream {

struct PartitionOwner {
  uint32_t partition;
  uint64_t generation;
};

// A queue owns a separate directory even when its slot numbers overlap the Redis cluster.
class PartitionSlots {
 public:
  explicit PartitionSlots(PartitionLayout configured)
      : moves(configured.first, configured.count),
        configured_(std::move(configured)),
        managed_(configured_.count > 1 || !configured_.mapping.empty() ||
                 configured_.tags != LockTagOptions{}) {
  }

  // Only the first partition's apply callback publishes the committed routing policy.
  void Observe(const std::optional<PartitionLayout>& layout);
  bool Ready() const {
    return count_.load(std::memory_order_acquire) != 0 && moves.CoversDirectory();
  }
  bool Managed() const {
    return managed_;
  }
  const PartitionLayout& configured() const {
    return configured_;
  }
  std::optional<PartitionLayout> Committed() const;

  uint16_t Slot(const Request& enqueue) const;
  PartitionOwner Lookup(uint16_t slot) const {
    if (auto owner = moves.Lookup(slot))
      return {owner->partition, owner->generation};
    return {
        configured_.first + uint32_t(slot) * count_.load(std::memory_order_acquire) / kSlotCount,
        1};
  }

  SlotMoveDriver moves;

 private:
  const PartitionLayout configured_;
  const bool managed_;
  std::atomic<uint32_t> count_{0};
};

// Routes one logical NATS consumer across this queue's Raft groups. Single-group listeners
// keep using the direct queue handler. Network work is bounded and owned by one proactor.
class PartitionRouter {
 public:
  using Leader = std::function<int32_t(uint32_t)>;
  PartitionRouter(Resource first, uint32_t count, int32_t node, const PartitionSlots& slots,
                  cluster::raft::VoterConnections addresses, std::string credential,
                  util::fb2::ProactorBase* owner, util::fb2::EventCount* changed, Leader leader,
                  Listener::Handler local);
  ~PartitionRouter();
  bool Submit(Request request, std::shared_ptr<const std::atomic_bool> closed,
              Listener::Reply reply);

  // Call after the NATS listener stops accepting requests, while local groups still run.
  void Drain();

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace dfly::stream
