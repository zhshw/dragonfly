// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/lease_credits.h"

namespace dfly::stream {
using namespace std;

void CreditTransfer::Encode(string* out) const {
  Put(static_cast<uint8_t>(op), out);
  Put(peer, out);
  Put(request, out);
  Put(amount, out);
}

optional<CreditTransfer> CreditTransfer::Decode(Reader* in) {
  uint8_t op;
  CreditTransfer record;
  if (!in->Number(&op) || !in->Number(&record.peer) || !in->Number(&record.request) ||
      !in->Number(&record.amount) || op < 1 || op > 3)
    return nullopt;
  record.op = static_cast<CreditOp>(op);
  return record;
}

bool LeaseCredits::Apply(const CreditTransfer& t, const PartitionLayout& layout, uint32_t partition,
                         size_t leased, uint64_t next_revision) {
  if (next_revision <= revision || !t.amount || t.peer < layout.first ||
      t.peer - layout.first >= 64 || (t.op == CreditOp::kRequest) != (partition == t.peer))
    return false;
  switch (t.op) {
    case CreditOp::kRequest:
      if (requested || t.request != next_revision || t.amount > layout.max_inflight)
        return false;
      request = t.request;
      requested = t.amount;
      break;
    case CreditOp::kGive: {
      auto& grant = sent[t.peer];
      if (t.request <= grant.request || leased > allowance || t.amount > allowance - leased ||
          t.amount > UINT64_MAX - grant.total)
        return false;
      allowance -= t.amount;
      grant.request = t.request;
      grant.total += t.amount;
      break;
    }
    case CreditOp::kReceive: {
      auto& prev = received[t.peer];
      if (t.amount <= prev || t.amount - prev > layout.max_inflight - allowance)
        return false;
      allowance += t.amount - prev;
      prev = t.amount;
      requested = 0;
      break;
    }
  }
  revision = next_revision;
  return true;
}

void LeaseCredits::Encode(string* out) const {
  Put(revision, out);
  Put(request, out);
  Put(requested, out);
  Put(allowance, out);
  Put<uint16_t>(sent.size(), out);
  for (auto [peer, grant] : sent) {
    Put(peer, out);
    Put(grant.request, out);
    Put(grant.total, out);
  }
  Put<uint16_t>(received.size(), out);
  for (auto [peer, total] : received) {
    Put(peer, out);
    Put(total, out);
  }
}

bool LeaseCredits::Decode(Reader* in, const PartitionLayout& layout, uint32_t partition) {
  auto valid = [&](uint32_t p) {
    return p != partition && p >= layout.first && p - layout.first < 64;
  };
  uint16_t count;
  if (!in->Number(&revision) || !in->Number(&request) || !in->Number(&requested) ||
      !in->Number(&allowance) || allowance > layout.max_inflight ||
      requested > layout.max_inflight || request > revision || (requested && !request) ||
      !in->Number(&count) || count > 63)
    return false;
  uint64_t balance = layout.InitialCredits(partition);
  for (unsigned i = 0; i < count; ++i) {
    uint32_t peer;
    Grant grant;
    if (!in->Number(&peer) || !valid(peer) || !in->Number(&grant.request) || !grant.request ||
        !in->Number(&grant.total) || !grant.total || !sent.emplace(peer, grant).second)
      return false;
    balance -= grant.total;
  }
  if (!in->Number(&count) || count > 63)
    return false;
  for (unsigned i = 0; i < count; ++i) {
    uint32_t peer;
    uint64_t total;
    if (!in->Number(&peer) || !valid(peer) || !in->Number(&total) || !total ||
        !received.emplace(peer, total).second)
      return false;
    balance += total;
  }

  // The unsigned sum also holds across many generations of transfers.
  return balance == allowance;
}

}  // namespace dfly::stream
