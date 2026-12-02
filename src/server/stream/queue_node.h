// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/status/status.h>

#include <cstdint>
#include <filesystem>
#include <string>

#include "server/stream/queue_state.h"

namespace util {
class AcceptServer;
class ProactorPool;
}  // namespace util

namespace dfly::stream {

struct QueueOptions {
  std::filesystem::path dir;
  std::string cluster_id;
  int32_t node_id;
  std::string raft_listen;
  std::string raft_voters;
  std::string listen;
  std::string stream_voters;
  std::string queue_id;
  // First partition ID. The process serves `partitions` consecutive IDs from it.
  uint32_t partition;
  uint32_t lease_ms;
  uint32_t max_inflight;
  uint64_t max_log_bytes;
  std::string credential;
  std::string nats_listen;
  std::string nats_voters;
  ReceiptPolicy receipts;

  // Applied once with a RetryPolicy record when it differs from the default.
  RetryPolicy retry;
  uint32_t partitions = 1;
  std::string nats_mapping;
  std::string admin_credential;
  bool bucket_consumers = false;
  LockTagOptions tags = {};
  uint32_t publish_depth = 1;
};

absl::Status RunQueue(QueueOptions options, util::ProactorPool* pool, util::AcceptServer* acceptor);

}  // namespace dfly::stream
