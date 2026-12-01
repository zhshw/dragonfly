// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include "server/lock_tag.h"
#include "server/stream/protocol.h"

namespace dfly::stream {

// The first group commits this initial assignment. Increasing process capacity opens groups
// without changing the owners of existing slots. Other groups persist the same assignment
// before accepting routed writes so WAL replay can check ownership independently.
struct PartitionLayout {
  uint32_t first;
  uint32_t count;
  std::string mapping;

  uint32_t max_inflight;
  bool bucket_consumers = false;
  LockTagOptions tags = {};

  uint32_t InitialCredits(uint32_t partition) const {
    const uint32_t index = partition - first;
    return index < count ? max_inflight / count + (index < max_inflight % count) : 0;
  }

  uint32_t Owner(uint16_t slot) const {
    return first + uint32_t(slot) * count / kSlotCount;
  }

  void Encode(std::string* out) const {
    Put(first, out);
    Put(count, out);
    PutString(mapping, out);
    Put(max_inflight, out);
    Put<uint8_t>(bucket_consumers, out);
    PutString(tags.prefix, out);
    Put<uint8_t>(tags.open_locktag, out);
    Put<uint8_t>(tags.close_locktag, out);
    Put<uint32_t>(tags.skip_n_end_delimiters, out);
  }

  static std::optional<PartitionLayout> Decode(Reader* in) {
    PartitionLayout layout;
    std::string_view mapping;
    uint8_t filtered;
    if (!in->Number(&layout.first) || !in->Number(&layout.count) || !in->String(&mapping) ||
        !in->Number(&layout.max_inflight) || !layout.max_inflight || layout.max_inflight > 65536 ||
        !layout.count || layout.count > 64 || uint64_t(layout.first) + layout.count > 65536 ||
        mapping.size() > 2 * kMaxSubject + 1 || !in->Number(&filtered) || filtered > 1 ||
        (filtered && mapping.empty()))
      return std::nullopt;
    std::string_view prefix;
    uint8_t open, close;
    if (!in->String(&prefix) || prefix.size() > kMaxSubject || !in->Number(&open) ||
        !in->Number(&close) || (open != close && (open != '{' || close != '}')) ||
        !in->Number(&layout.tags.skip_n_end_delimiters))
      return std::nullopt;
    layout.tags.prefix = prefix;
    layout.tags.open_locktag = open;
    layout.tags.close_locktag = close;
    layout.mapping = mapping;
    layout.bucket_consumers = filtered;
    return layout;
  }

  bool operator==(const PartitionLayout&) const = default;
};

}  // namespace dfly::stream
