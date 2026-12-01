// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/slot_move_driver.h"

#include <algorithm>

#include "server/stream/queue_state.h"

namespace dfly::stream {
using namespace std;

void SlotMoveDriver::Publish(const QueueState& state) {
  const auto partition = state.policy.resource.partition;
  locals_[partition - first_].store(make_shared<const Locals>(state.moves.local));
  if (partition == first_) {
    auto view = make_shared<Directory>();
    view->owners = state.moves.owners;
    if (state.moves.active)
      view->active = state.moves.directory.at(*state.moves.active);
    bool covered = ranges::all_of(
        view->owners, [&](const auto& slot) { return slot.second.partition - first_ < capacity_; });
    if (view->active)
      covered &= view->active->move.target - first_ < capacity_ &&
                 view->active->move.source - first_ < capacity_;
    directory_.store(view);
    changed_owners_ = !view->owners.empty();
    active_ = view->active.has_value();
    covered_ = covered;
  }
  if (wake_ && !stopping_)
    wake_();
}

void SlotMoveDriver::SetClock(uint32_t partition, uint64_t clock,
                              optional<uint64_t> next_exported) {
  const auto i = partition - first_;
  const auto previous = clocks_[i].exchange(clock);
  if (next_exported_[i] && previous < *next_exported_[i] && clock >= *next_exported_[i] && wake_ &&
      !stopping_)
    wake_();
  next_exported_[i] = next_exported;
}

uint64_t SlotMoveDriver::Clock(uint32_t partition) const {
  return partition >= first_ && partition - first_ < capacity_ ? clocks_[partition - first_].load()
                                                               : 0;
}

optional<SlotOwner> SlotMoveDriver::Lookup(uint16_t slot) const {
  if (!changed_owners_.load(memory_order_acquire))
    return nullopt;
  const auto view = directory_.load();
  auto it = view->owners.find(slot);
  return it == view->owners.end() ? nullopt : optional{it->second};
}

optional<string> SlotMoveDriver::Next(const QueueState& state,
                                      absl::FunctionRef<bool(uint64_t)> fits) const {
  if (!active_ || !covered_)
    return nullopt;
  auto ctrl = directory_.load();
  if (!ctrl || !ctrl->active)
    return nullopt;
  const auto& [move, phase] = *ctrl->active;
  const auto here = state.policy.resource.partition;
  const auto source = locals_[move.source - first_].load();
  const auto target = locals_[move.target - first_].load();
  auto progress = [&](uint32_t group, const shared_ptr<const Locals>& view) -> const LocalMove* {
    const auto* table = here == group ? &state.moves.local : view.get();
    if (!table)
      return nullptr;
    auto it = table->find(move.slot);
    return it == table->end() || it->second.move != move ? nullptr : &it->second;
  };
  auto p = progress(move.source, source);
  auto q = progress(move.target, target);
  if (auto own = state.moves.local.find(move.slot);
      own != state.moves.local.end() && (here == move.source || here == move.target) &&
      own->second.move != move && own->second.move.generation >= move.generation)
    return nullopt;
  if (phase == MovePhase::kStart) {
    if (here == move.source && !p) {
      const uint64_t entries = state.moves.ExportCount(state, move.slot);
      const bool available = fits(entries * (MovedReceipt::kEncodedBytes + 8) + 256);
      return MoveRecord(available ? MovePhase::kFreeze : MovePhase::kSourceFull, move);
    }
    if (here == first_ &&
        ((p && p->phase == MovePhase::kSourceFull) || (q && q->phase == MovePhase::kTargetFull)))
      return MoveRecord(MovePhase::kRollback, move);
    if (here == move.target && p && p->image && (!q || q->phase == MovePhase::kPage)) {
      const auto& image = *p->image;
      uint32_t index = q ? q->pages : 0;
      if (index < image.pages.size()) {
        const size_t size = image.pages[index].size();
        const uint64_t count =
            state.enqueues.size() + state.moves.receipt_count + size / MovedReceipt::kEncodedBytes;
        if ((state.receipt_policy && count > state.receipt_policy->max_enqueue) ||
            !fits(size * 2 + 256))
          return MoveRecord(MovePhase::kTargetFull, move);
        auto value = MoveRecord(MovePhase::kPage, move);
        Put(index, &value);
        PutBlob(image.pages[index], &value);
        return value;
      }
      auto value = MoveRecord(MovePhase::kInstalled, move);
      Put<uint32_t>(image.pages.size(), &value);
      value.append(reinterpret_cast<const char*>(image.digest.data()), image.digest.size());
      return value;
    }
    if (here == first_ && q && q->phase == MovePhase::kInstalled)
      return MoveRecord(MovePhase::kCutover, move);
  } else if (phase == MovePhase::kRollback) {
    if (here == move.source && p &&
        (p->phase == MovePhase::kFreeze || p->phase == MovePhase::kSourceFull))
      return MoveRecord(MovePhase::kThaw, move);
    if (here == first_ && p && p->phase == MovePhase::kThaw)
      return MoveRecord(MovePhase::kAborted, move);
  } else {
    if (here == move.target && q && q->phase == MovePhase::kInstalled)
      return MoveRecord(MovePhase::kActivate, move);
    if (here == move.source && p && p->phase == MovePhase::kFreeze &&
        ranges::none_of(state.messages, [&](const auto& item) {
          return state.PinsSlot(item.second, item.first, move.slot);
        }))
      return MoveRecord(MovePhase::kDrained, move);
    if (here == first_ && phase == MovePhase::kCutover && p && p->phase == MovePhase::kDrained)
      return MoveRecord(MovePhase::kConfirm, move);
    if (phase == MovePhase::kConfirm) {
      if (here == move.target && q && q->phase == MovePhase::kActivate)
        return MoveRecord(MovePhase::kUnfence, move);
      if (here == move.source && p && p->phase == MovePhase::kDrained && q &&
          q->phase == MovePhase::kUnfence)
        return MoveRecord(MovePhase::kRelease, move);
      if (here == first_ && p && p->phase == MovePhase::kRelease)
        return MoveRecord(MovePhase::kDone, move);
    }
  }
  return nullopt;
}

}  // namespace dfly::stream
