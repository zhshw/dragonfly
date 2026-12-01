// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <map>

#include "server/stream/partition_layout.h"

namespace dfly::stream {

enum class CreditOp : uint8_t { kRequest = 1, kGive, kReceive };

struct CreditTransfer {
  CreditOp op;
  uint32_t peer;
  uint64_t request;
  uint64_t amount;

  void Encode(std::string* out) const;
  static std::optional<CreditTransfer> Decode(Reader* in);
};

// Each outstanding Lease consumes one local credit. A committed Give deducts spare credits
// before the recipient can use them. Cumulative counters make replay and skipped updates safe.
struct LeaseCredits {
  struct Grant {
    uint64_t request = 0;
    uint64_t total = 0;
  };
  uint32_t allowance = 0;
  uint32_t requested = 0;
  uint64_t request = 0;
  uint64_t revision = 0;
  std::map<uint32_t, Grant> sent;
  std::map<uint32_t, uint64_t> received;

  bool Apply(const CreditTransfer& transfer, const PartitionLayout& layout, uint32_t partition,
             size_t leased, uint64_t next_revision);
  void Encode(std::string* out) const;
  bool Decode(Reader* in, const PartitionLayout& layout, uint32_t partition);
};

}  // namespace dfly::stream
