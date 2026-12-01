// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/partition_rpc.h"

#include <gtest/gtest.h>

namespace dfly::stream {
namespace {
using namespace std;
using namespace cluster::raft::protocol;

template <typename Request> Request Addressed(int32_t partition) {
  Request request;
  auto& topic = request.topics.emplace_back();
  if constexpr (is_same_v<Request, FetchRequest>)
    topic.partitions.emplace_back().partition = partition;
  else
    topic.partitions.emplace_back().partition_index = partition;
  return request;
}

TEST(PartitionRpcTest, RoutesEachRequestToItsPartition) {
  PartitionRpc rpc;
  vector<int> calls;
  for (int32_t partition : {3, 4}) {
    PartitionRpc::Handlers handlers;
    handlers.vote = [&, partition](int16_t, const VoteRequest&, VoteResponse*) {
      calls.push_back(partition);
      return error_code{};
    };
    handlers.fetch = [&, partition](int16_t, const FetchRequest&, FetchResponse*) {
      calls.push_back(partition * 10);
      return error_code{};
    };
    rpc.Add(partition, std::move(handlers));
  }
  auto router = rpc.Router();
  VoteResponse vote;
  FetchResponse fetch;
  EXPECT_FALSE(router.vote(0, Addressed<VoteRequest>(4), &vote));
  EXPECT_FALSE(router.vote(0, Addressed<VoteRequest>(3), &vote));
  EXPECT_FALSE(router.fetch(0, Addressed<FetchRequest>(4), &fetch));
  EXPECT_EQ(calls, (vector<int>{4, 3, 40}));

  // Unknown, missing or multiple partitions reach no group.
  EXPECT_EQ(router.vote(0, Addressed<VoteRequest>(5), &vote), errc::invalid_argument);
  EXPECT_EQ(router.vote(0, VoteRequest{}, &vote), errc::invalid_argument);
  auto both = Addressed<VoteRequest>(3);
  both.topics.front().partitions.emplace_back().partition_index = 4;
  EXPECT_EQ(router.vote(0, both, &vote), errc::invalid_argument);
  DescribeQuorumResponse describe;
  EXPECT_EQ(router.describe_quorum(0, Addressed<DescribeQuorumRequest>(3), &describe),
            errc::invalid_argument);
  EXPECT_EQ(calls.size(), 3);
  EXPECT_FALSE(router.add_voter);
}

}  // namespace
}  // namespace dfly::stream
