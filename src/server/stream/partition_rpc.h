// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <map>
#include <optional>
#include <system_error>

#include "server/cluster/raft/protocol/rpc_frame.h"

namespace dfly::stream {

// One Raft listener serves every queue partition in the process. Each request names exactly
// one partition, and the router hands it to that group's handlers. Requests for an unknown
// partition fail without touching any group.
class PartitionRpc {
 public:
  using Handlers = cluster::raft::protocol::RpcHandlers;

  void Add(int32_t partition, Handlers handlers) {
    groups_.insert_or_assign(partition, std::move(handlers));
  }

  Handlers Router() const;

  // Returns the single partition a request addresses, or nullopt when it names none or several.
  template <typename Request> static std::optional<int32_t> Partition(const Request& request);

 private:
  template <typename Request, typename Response>
  using Member = cluster::raft::protocol::RpcHandler<Request, Response> Handlers::*;

  template <typename Request, typename Response>
  cluster::raft::protocol::RpcHandler<Request, Response> Forward(
      Member<Request, Response> member) const {
    return [this, member](int16_t version, const Request& request, Response* response) {
      auto partition = Partition(request);
      auto group = partition ? groups_.find(*partition) : groups_.end();
      if (group == groups_.end() || !(group->second.*member))
        return std::make_error_code(std::errc::invalid_argument);
      return (group->second.*member)(version, request, response);
    };
  }

  std::map<int32_t, Handlers> groups_;
};

template <typename Request> std::optional<int32_t> PartitionRpc::Partition(const Request& request) {
  using namespace cluster::raft::protocol;
  if (request.topics.size() != 1 || request.topics.front().partitions.size() != 1)
    return std::nullopt;
  const auto& part = request.topics.front().partitions.front();
  if constexpr (std::is_same_v<Request, FetchRequest> ||
                std::is_same_v<Request, FetchSnapshotRequest>) {
    return part.partition;
  } else {
    return part.partition_index;
  }
}

inline PartitionRpc::Handlers PartitionRpc::Router() const {
  Handlers router;
  router.vote = Forward(&Handlers::vote);
  router.begin_epoch = Forward(&Handlers::begin_epoch);
  router.end_epoch = Forward(&Handlers::end_epoch);
  router.describe_quorum = Forward(&Handlers::describe_quorum);
  router.fetch_snapshot = Forward(&Handlers::fetch_snapshot);
  router.fetch = Forward(&Handlers::fetch);
  return router;
}

}  // namespace dfly::stream
