// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/slot_move.h"

#include <algorithm>
#include <cstring>

#include "server/stream/queue_state.h"

namespace dfly::stream {
using namespace std;
namespace {

using Hash = array<uint8_t, 32>;
constexpr size_t kPageSize = 32 << 10;

string_view Bytes(const Hash& hash) {
  return {reinterpret_cast<const char*>(hash.data()), hash.size()};
}

bool ReadHash(Reader* in, Hash* hash) {
  string_view bytes;
  if (!in->Bytes(hash->size(), &bytes))
    return false;
  memcpy(hash->data(), bytes.data(), bytes.size());
  return true;
}

Hash Extend(const Hash& previous, string_view page) {
  string bytes(Bytes(previous));
  bytes.append(page);
  return Digest(bytes);
}

bool DirectoryPhase(MovePhase phase) {
  return phase == MovePhase::kStart || phase == MovePhase::kCutover ||
         phase == MovePhase::kConfirm || phase == MovePhase::kDone ||
         phase == MovePhase::kRollback || phase == MovePhase::kAborted;
}

bool SourcePhase(MovePhase phase) {
  return phase == MovePhase::kFreeze || phase == MovePhase::kDrained ||
         phase == MovePhase::kRelease || phase == MovePhase::kThaw ||
         phase == MovePhase::kSourceFull;
}

auto FreezeImage(const QueueState& state, uint16_t slot) {
  auto image = make_shared<MoveImage>();
  string page;
  auto flush = [&] {
    if (!page.empty()) {
      image->bytes += page.size();
      image->digest = Extend(image->digest, page);
      image->pages.push_back(std::move(page));
      page.clear();
    }
  };
  auto add = [&](const MovedReceipt& receipt) {
    receipt.Encode(&page);
    if (page.size() >= kPageSize)
      flush();
  };
  for (const auto& [id, r] : state.enqueues) {
    if (r.slot == slot || state.Legacy(r.slot, r.first)) {
      uint64_t expiry = state.receipt_policy
                            ? r.recorded_at + min<uint64_t>(state.receipt_policy->enqueue_ms,
                                                            UINT64_MAX - r.recorded_at)
                            : 0;
      add({id, state.policy.resource.partition, r.first, r.count, r.digest, expiry,
           state.Legacy(r.slot, r.first)});
    }
  }
  if (auto it = state.moves.receipts.find(slot); it != state.moves.receipts.end()) {
    for (const auto& [id, receipt] : it->second) {
      // Returning to the original group may find the same unclassified legacy receipt there.
      auto retained = state.enqueues.find(id);
      if (retained == state.enqueues.end() ||
          !state.Legacy(retained->second.slot, retained->second.first))
        add(receipt);
    }
  }
  flush();
  return image;
}

bool IsValid(const SlotMove& move, const PartitionLayout& layout) {
  return move.slot < kSlotCount && move.source != move.target && move.generation &&
         move.generation < UINT64_MAX && move.source >= layout.first &&
         move.target >= layout.first && move.source - layout.first < 64 &&
         move.target - layout.first < 64 && move.id != Id{};
}

}  // namespace

void SlotMove::Encode(string* out) const {
  PutId(id, out);
  Put(slot, out);
  Put(source, out);
  Put(target, out);
  Put(generation, out);
}

optional<SlotMove> SlotMove::Decode(Reader* in) {
  SlotMove move;
  if (!in->Identifier(&move.id) || !in->Number(&move.slot) || !in->Number(&move.source) ||
      !in->Number(&move.target) || !in->Number(&move.generation))
    return nullopt;
  return move;
}

void MovedReceipt::Encode(string* out) const {
  PutId(id, out);
  Put(origin, out);
  Put(first, out);
  Put(count, out);
  out->append(Bytes(digest));
  Put(expiry, out);
  Put<uint8_t>(legacy, out);
}

bool MovedReceipt::Decode(Reader* in, MovedReceipt* r) {
  uint8_t legacy;
  const bool valid = in->Identifier(&r->id) && in->Number(&r->origin) && r->origin < 65536 &&
                     in->Number(&r->first) && r->first && in->Number(&r->count) && r->count &&
                     r->count <= kMaxBatch && r->first <= (uint64_t{1} << 48) - r->count &&
                     ReadHash(in, &r->digest) && in->Number(&r->expiry) && in->Number(&legacy) &&
                     legacy <= 1;
  if (valid)
    r->legacy = legacy;
  return valid;
}

string MoveRecord(MovePhase phase, const SlotMove& move) {
  string value = RecordValue(Record::kSlotMove);
  Put(static_cast<uint8_t>(phase), &value);
  move.Encode(&value);
  return value;
}

SlotOwner SlotMoves::Owner(const PartitionLayout& layout, uint16_t slot) const {
  const auto it = owners.find(slot);
  return it == owners.end() ? SlotOwner{layout.Owner(slot), 1} : it->second;
}

SlotOwner SlotMoves::LocalOwner(const PartitionLayout& layout, uint16_t slot) const {
  const auto it = local.find(slot);
  if (it == local.end())
    return {layout.Owner(slot), 1};
  const auto& [move, phase] = static_cast<const MoveProgress&>(it->second);
  if (phase == MovePhase::kThaw || phase == MovePhase::kTargetFull)
    return {move.source, move.generation + 1};
  if (phase == MovePhase::kSourceFull || phase == MovePhase::kFreeze || phase == MovePhase::kPage ||
      phase == MovePhase::kInstalled)
    return {move.source, move.generation};
  return {move.target, move.generation + 1};
}

bool SlotMoves::Frozen(uint16_t slot) const {
  auto it = local.find(slot);
  return it != local.end() &&
         (it->second.phase == MovePhase::kFreeze || it->second.phase == MovePhase::kSourceFull);
}

bool SlotMoves::Fenced(uint16_t slot) const {
  auto it = local.find(slot);
  return it != local.end() &&
         (it->second.phase == MovePhase::kPage || it->second.phase == MovePhase::kInstalled ||
          it->second.phase == MovePhase::kActivate);
}

bool SlotMoves::Apply(MovePhase phase, const SlotMove& move, Reader* in, QueueState* state) {
  const auto& layout = *state->layout;
  const auto partition = state->policy.resource.partition;
  if (!IsValid(move, layout))
    return false;
  if (DirectoryPhase(phase)) {
    if (partition != layout.first)
      return false;
    if (phase == MovePhase::kStart) {
      auto owner = Owner(layout, move.slot);
      if (active || owner.partition != move.source || owner.generation != move.generation ||
          !directory.emplace(move.id, MoveProgress{move, phase}).second)
        return false;
      active = move.id;
      return true;
    }
    auto it = directory.find(move.id);
    if (active != move.id || it == directory.end() || it->second.move != move)
      return false;
    const auto before = it->second.phase;
    if (phase == MovePhase::kCutover && before == MovePhase::kStart)
      owners[move.slot] = {move.target, move.generation + 1};
    else if (phase == MovePhase::kRollback && before == MovePhase::kStart)
      owners[move.slot] = {move.source, move.generation + 1};
    else if ((phase == MovePhase::kDone && before == MovePhase::kConfirm) ||
             (phase == MovePhase::kAborted && before == MovePhase::kRollback))
      active.reset();
    else if (phase != MovePhase::kConfirm || before != MovePhase::kCutover)
      return false;
    it->second.phase = phase;
    return true;
  }
  if (partition != (SourcePhase(phase) ? move.source : move.target))
    return false;

  auto it = local.find(move.slot);
  if (it == local.end() || it->second.move != move) {
    if (it != local.end() &&
        (move.generation <= it->second.move.generation ||
         (it->second.phase != MovePhase::kRelease && it->second.phase != MovePhase::kUnfence &&
          it->second.phase != MovePhase::kTargetFull && it->second.phase != MovePhase::kThaw)))
      return false;
    if (phase == MovePhase::kFreeze || phase == MovePhase::kSourceFull) {
      auto owner = LocalOwner(layout, move.slot);
      if (owner.partition != partition || owner.generation != move.generation)
        return false;
      if (phase == MovePhase::kSourceFull) {
        local[move.slot] = LocalMove{{move, phase}, {}};
        return true;
      }
      if (state->receipt_policy) {
        for (const auto& [id, r] : state->enqueues) {
          if (r.slot == move.slot || state->Legacy(r.slot, r.first)) {
            auto expiry = r.recorded_at + min<uint64_t>(state->receipt_policy->enqueue_ms,
                                                        UINT64_MAX - r.recorded_at);
            if (expiry > state->receipt_time)
              exported_expiries.insert(expiry);
          }
        }
      }
      auto image = FreezeImage(*state, move.slot);
      frozen_bytes += image->bytes;
      local[move.slot] = LocalMove{{move, phase}, std::move(image)};
      return true;
    }
    if (phase != MovePhase::kPage && phase != MovePhase::kInstalled &&
        phase != MovePhase::kTargetFull)
      return false;
    it = local.insert_or_assign(move.slot, LocalMove{{move, MovePhase::kPage}, {}}).first;
  }
  auto& progress = it->second;
  const auto before = progress.phase;
  if (phase == MovePhase::kPage && before == MovePhase::kPage) {
    uint32_t index;
    string_view bytes;
    if (!in->Number(&index) || index != progress.pages || !in->Blob(&bytes) || bytes.empty() ||
        bytes.size() > kPageSize + 128)
      return false;
    if (bytes.size() % MovedReceipt::kEncodedBytes ||
        (state->receipt_policy &&
         state->enqueues.size() + receipt_count + bytes.size() / MovedReceipt::kEncodedBytes >
             state->receipt_policy->max_enqueue))
      return false;
    Reader page(bytes);
    auto& table = receipts[move.slot];
    while (!page.remaining().empty()) {
      MovedReceipt r;
      if (!MovedReceipt::Decode(&page, &r) || !table.emplace(r.id, r).second)
        return false;
      ++receipt_count;
      if (r.expiry) {
        auto [it, inserted] = next_expiry.try_emplace(r.origin, r.expiry);
        it->second = min(it->second, r.expiry);
      }
    }
    progress.digest = Extend(progress.digest, bytes);
    ++progress.pages;
  } else if (phase == MovePhase::kInstalled && before == MovePhase::kPage) {
    uint32_t count;
    Hash expected;
    if (!in->Number(&count) || count != progress.pages || !ReadHash(in, &expected) ||
        expected != progress.digest)
      return false;
  } else if (phase == MovePhase::kDrained && before == MovePhase::kFreeze) {
    if (ranges::any_of(state->messages, [&](const auto& item) {
          return state->PinsSlot(item.second, item.first, move.slot);
        }))
      return false;
  } else if (phase == MovePhase::kRelease && before == MovePhase::kDrained) {
    erase_if(state->enqueues, [&](const auto& item) { return item.second.slot == move.slot; });
    state->RebuildReceiptIndex();
    receipts.erase(move.slot);
    RebuildExpiry();
    frozen_bytes -= progress.image->bytes;
    progress.image.reset();
  } else if (phase == MovePhase::kTargetFull && before == MovePhase::kPage) {
    receipts.erase(move.slot);
    RebuildExpiry();
  } else if (phase == MovePhase::kThaw &&
             (before == MovePhase::kFreeze || before == MovePhase::kSourceFull)) {
    if (progress.image) {
      frozen_bytes -= progress.image->bytes;
      progress.image.reset();
    }
  } else if (!((phase == MovePhase::kActivate && before == MovePhase::kInstalled) ||
               (phase == MovePhase::kUnfence && before == MovePhase::kActivate))) {
    return false;
  }
  progress.phase = phase;
  return true;
}

size_t SlotMoves::ExportCount(const QueueState& state, uint16_t slot) const {
  size_t count = ranges::count_if(state.enqueues, [&](const auto& item) {
    return item.second.slot == slot || state.Legacy(item.second.slot, item.second.first);
  });
  if (auto it = receipts.find(slot); it != receipts.end())
    count += it->second.size();
  return count;
}

uint64_t SlotMoves::SnapshotBytes() const {
  // Includes framing of frozen pages, the imported receipt table and both progress maps.
  return frozen_bytes + (frozen_bytes >> 10) + receipt_count * MovedReceipt::kEncodedBytes +
         local.size() * 100 + directory.size() * 48 + exported_expiries.size() * 8;
}

void SlotMoves::RebuildExpiry() {
  next_expiry.clear();
  receipt_count = 0;
  for (const auto& [slot, table] : receipts) {
    for (const auto& [id, r] : table) {
      ++receipt_count;
      if (r.expiry) {
        auto [it, inserted] = next_expiry.try_emplace(r.origin, r.expiry);
        it->second = min(it->second, r.expiry);
      }
    }
  }
}

void SlotMoves::Encode(string* out) const {
  Put(revision, out);
  Put<uint32_t>(exported_expiries.size(), out);
  for (auto time : exported_expiries)
    Put(time, out);
  Put<uint32_t>(directory.size(), out);
  for (const auto& [id, p] : directory) {
    p.move.Encode(out);
    Put(static_cast<uint8_t>(p.phase), out);
  }
  Put<uint16_t>(local.size(), out);
  for (const auto& [slot, p] : local) {
    p.move.Encode(out);
    Put(static_cast<uint8_t>(p.phase), out);
    Put(p.pages, out);
    out->append(Bytes(p.digest));
    if (p.image) {
      Put<uint32_t>(p.image->pages.size(), out);
      for (const auto& page : p.image->pages)
        PutBlob(page, out);
    }
  }
  Put<uint16_t>(receipts.size(), out);
  for (const auto& [slot, table] : receipts) {
    Put(slot, out);
    Put<uint32_t>(table.size(), out);
    for (const auto& [id, r] : table)
      r.Encode(out);
  }
}

bool SlotMoves::Decode(Reader* in, const PartitionLayout& layout, uint32_t partition) {
  uint32_t count;
  if (!in->Number(&revision) || !revision || !in->Number(&count))
    return false;
  for (uint32_t i = 0; i < count; ++i) {
    uint64_t time;
    if (!in->Number(&time) || !time || !exported_expiries.insert(time).second)
      return false;
  }
  if (!in->Number(&count) || (partition != layout.first && count))
    return false;
  for (uint32_t i = 0; i < count; ++i) {
    auto m = SlotMove::Decode(in);
    uint8_t step;
    if (!m || !IsValid(*m, layout) || !in->Number(&step))
      return false;
    auto phase = static_cast<MovePhase>(step);
    if (!DirectoryPhase(phase) || !directory.emplace(m->id, MoveProgress{*m, phase}).second)
      return false;
    if (phase != MovePhase::kDone && phase != MovePhase::kAborted) {
      if (active)
        return false;
      active = m->id;
    }
    if (phase != MovePhase::kStart) {
      auto& owner = owners[m->slot];
      if (owner.generation < m->generation + 1)
        owner = {
            (phase == MovePhase::kRollback || phase == MovePhase::kAborted) ? m->source : m->target,
            m->generation + 1};
    }
  }
  uint16_t slots;
  if (!in->Number(&slots) || slots > kSlotCount)
    return false;
  for (unsigned i = 0; i < slots; ++i) {
    auto m = SlotMove::Decode(in);
    uint8_t step;
    if (!m || !IsValid(*m, layout) || !in->Number(&step) || step < 1 ||
        step > static_cast<uint8_t>(MovePhase::kSourceFull))
      return false;
    auto phase = static_cast<MovePhase>(step);
    if (DirectoryPhase(phase) || partition != (SourcePhase(phase) ? m->source : m->target))
      return false;
    LocalMove p{{*m, phase}, {}};
    if (!in->Number(&p.pages) || !ReadHash(in, &p.digest))
      return false;
    if (phase == MovePhase::kFreeze || phase == MovePhase::kDrained) {
      auto image = make_shared<MoveImage>();
      if (!in->Number(&count))
        return false;
      for (uint32_t j = 0; j < count; ++j) {
        string_view page;
        if (!in->Blob(&page) || page.empty() || page.size() > kPageSize + 128)
          return false;
        image->bytes += page.size();
        image->digest = Extend(image->digest, page);
        image->pages.emplace_back(page);
      }
      frozen_bytes += image->bytes;
      p.image = std::move(image);
    }
    if (!local.emplace(m->slot, std::move(p)).second)
      return false;
  }
  if (!in->Number(&slots) || slots > kSlotCount)
    return false;
  for (unsigned i = 0; i < slots; ++i) {
    uint16_t slot;
    if (!in->Number(&slot) || !local.contains(slot) || receipts.contains(slot) ||
        !in->Number(&count))
      return false;
    auto& table = receipts[slot];
    for (uint32_t j = 0; j < count; ++j) {
      MovedReceipt r;
      if (!MovedReceipt::Decode(in, &r) || !table.emplace(r.id, r).second)
        return false;
    }
  }
  RebuildExpiry();
  return true;
}

}  // namespace dfly::stream
