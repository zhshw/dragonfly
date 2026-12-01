// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/functional/function_ref.h>

#include <array>
#include <atomic>
#include <functional>
#include <memory>

#include "server/stream/slot_move.h"

namespace dfly::stream {

// Reads committed observations from other local replicas. Each decision becomes a record on
// the acting group's leader, so a process crash only delays the next step.
class SlotMoveDriver {
 public:
  SlotMoveDriver(uint32_t first, uint32_t capacity) : first_(first), capacity_(capacity) {
  }
  void SetWake(std::function<void()> wake) {
    wake_ = std::move(wake);
  }
  void Stop() {
    stopping_ = true;
  }
  void Publish(const QueueState& state);
  std::optional<SlotOwner> Lookup(uint16_t slot) const;
  std::optional<std::string> Next(const QueueState& state,
                                  absl::FunctionRef<bool(uint64_t)> fits) const;
  void SetClock(uint32_t partition, uint64_t clock, std::optional<uint64_t> next_exported);
  uint64_t Clock(uint32_t partition) const;
  bool CoversDirectory() const {
    return covered_.load();
  }

 private:
  struct Directory {
    std::optional<MoveProgress> active;
    std::map<uint16_t, SlotOwner> owners;
  };
  using Locals = std::map<uint16_t, LocalMove>;
  const uint32_t first_;
  const uint32_t capacity_;
  std::atomic<std::shared_ptr<const Directory>> directory_;
  std::atomic_bool changed_owners_{false};
  std::atomic_bool active_{false};
  std::atomic_bool covered_{true};
  std::array<std::atomic<std::shared_ptr<const Locals>>, 64> locals_;
  std::array<std::atomic<uint64_t>, 64> clocks_{};
  // Each partition updates its own entry from its serial apply callback.
  std::array<std::optional<uint64_t>, 64> next_exported_{};
  std::function<void()> wake_;
  std::atomic_bool stopping_{false};
};

}  // namespace dfly::stream
