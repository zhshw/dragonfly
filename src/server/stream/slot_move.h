// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <map>
#include <memory>
#include <set>

#include "server/stream/partition_layout.h"

namespace dfly::stream {
class QueueState;

enum class MovePhase : uint8_t {
  kStart = 1,
  kFreeze,
  kPage,
  kInstalled,
  kCutover,
  kActivate,
  kDrained,
  kConfirm,
  kUnfence,
  kRelease,
  kDone,
  kTargetFull,
  kRollback,
  kThaw,
  kAborted,
  kSourceFull
};

struct SlotMove {
  Id id;
  uint16_t slot;
  uint32_t source;
  uint32_t target;
  uint64_t generation;

  bool operator==(const SlotMove&) const = default;
  void Encode(std::string* out) const;
  static std::optional<SlotMove> Decode(Reader* in);
};

struct MoveProgress {
  SlotMove move;
  MovePhase phase;
};

struct MovedReceipt {
  static constexpr size_t kEncodedBytes = 16 + 4 + 8 + 2 + 32 + 8 + 1;
  Id id;
  uint32_t origin;
  uint64_t first;
  uint16_t count;
  std::array<uint8_t, 32> digest;
  // Expiry in the original issuing group's replicated receipt clock. Zero means indefinite.
  uint64_t expiry;
  bool legacy = false;

  void Encode(std::string* out) const;
  static bool Decode(Reader* in, MovedReceipt* receipt);
};

struct MoveImage {
  size_t bytes = 0;
  std::vector<std::string> pages;
  std::array<uint8_t, 32> digest{};
};

struct LocalMove : MoveProgress {
  // Source log and snapshots retain the image until Release. Targets verify pages before Install.
  std::shared_ptr<const MoveImage> image;
  uint32_t pages = 0;
  std::array<uint8_t, 32> digest{};
};

struct SlotOwner {
  uint32_t partition;
  uint64_t generation;
};

// Directory decisions live in the first queue Raft group. Source and target independently
// commit their fences and receipt pages on their own logs.
class SlotMoves {
 public:
  SlotOwner Owner(const PartitionLayout& layout, uint16_t slot) const;
  SlotOwner LocalOwner(const PartitionLayout& layout, uint16_t slot) const;
  bool Frozen(uint16_t slot) const;
  bool Fenced(uint16_t slot) const;
  bool Apply(MovePhase phase, const SlotMove& move, Reader* in, QueueState* state);
  void Encode(std::string* out) const;
  bool Decode(Reader* in, const PartitionLayout& layout, uint32_t partition);
  std::map<Id, MoveProgress> directory;
  std::optional<Id> active;
  std::map<uint16_t, SlotOwner> owners;
  std::map<uint16_t, LocalMove> local;
  std::map<uint16_t, std::map<Id, MovedReceipt>> receipts;
  void RebuildExpiry();
  size_t ExportCount(const QueueState& state, uint16_t slot) const;
  uint64_t SnapshotBytes() const;
  size_t frozen_bytes = 0;
  std::map<uint32_t, uint64_t> next_expiry;
  // Original clock deadlines of receipts exported from this group.
  std::set<uint64_t> exported_expiries;
  size_t receipt_count = 0;
  uint64_t revision = 0;
};

std::string MoveRecord(MovePhase phase, const SlotMove& move);

}  // namespace dfly::stream
