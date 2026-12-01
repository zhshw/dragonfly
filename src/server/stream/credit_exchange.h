// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <array>
#include <atomic>
#include <functional>
#include <memory>

#include "server/stream/lease_credits.h"

namespace dfly::stream {

// Every voter replicates every queue group. Read-only cumulative grants observed on its
// local replicas can be stale: importing the same or an older grant never mints a credit.
class CreditExchange {
 public:
  CreditExchange(uint32_t first, uint32_t count) : first_(first), count_(count) {
  }

  void SetWake(std::function<void()> wake) {
    wake_ = std::move(wake);
  }
  void Stop() {
    stopping_.store(true);
  }

  uint64_t changes() const {
    return changes_.load(std::memory_order_acquire);
  }

  void Publish(uint32_t partition, const LeaseCredits& credits) {
    peers_[partition - first_].store(std::make_shared<const LeaseCredits>(credits));
    changes_.fetch_add(1, std::memory_order_release);
    if (wake_ && !stopping_.load())
      wake_();
  }

  std::optional<CreditTransfer> Next(uint32_t partition, const LeaseCredits& self,
                                     uint32_t available) const {
    for (uint32_t i = 1; i < count_; ++i) {
      const uint32_t index = (partition - first_ + i) % count_;
      const uint32_t from = first_ + index;
      auto peer = peers_[index].load();
      if (!peer)
        continue;
      auto incoming = peer->sent.find(partition);
      auto previous = self.received.find(from);
      if (incoming != peer->sent.end() &&
          (previous == self.received.end() || previous->second < incoming->second.total)) {
        return CreditTransfer{CreditOp::kReceive, from, incoming->second.request,
                              incoming->second.total};
      }
      auto grant = self.sent.find(from);
      if (available && peer->requested &&
          (grant == self.sent.end() || grant->second.request < peer->request))
        return CreditTransfer{CreditOp::kGive, from, peer->request,
                              std::min(peer->requested, available)};
    }
    return std::nullopt;
  }

 private:
  const uint32_t first_;
  const uint32_t count_;
  std::array<std::atomic<std::shared_ptr<const LeaseCredits>>, 64> peers_;
  std::atomic<uint64_t> changes_{0};
  std::atomic_bool stopping_{false};
  std::function<void()> wake_;
};

}  // namespace dfly::stream
