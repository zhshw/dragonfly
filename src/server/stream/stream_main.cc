// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include <absl/flags/usage.h>
#include <absl/flags/usage_config.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <mimalloc-new-delete.h>
#include <signal.h>

#include <cstdlib>
#include <memory>

#include "base/init.h"
#include "server/process_init.h"
#include "server/stream/queue_node.h"
#include "server/version.h"
#include "util/accept_server.h"
#include "util/fibers/pool.h"

using namespace std;
using namespace dfly;
using absl::GetFlag;

ABSL_FLAG(string, dir, "", "Directory formatted by raft_storage.");
ABSL_FLAG(string, raft_listen, "", "Queue Raft replication endpoint.");
ABSL_FLAG(string, raft_cluster_id, "", "Cluster ID recorded by raft_storage format.");
ABSL_FLAG(int32_t, raft_node_id, -1, "Node ID recorded by raft_storage format.");
ABSL_FLAG(string, raft_quorum_voters, "", "Queue voters as comma-separated id@host:port entries.");
ABSL_FLAG(string, requirepass, "", "Stream credential; defaults to STREAMD_PASSWORD.");
ABSL_FLAG(string, user, "", "Drop privileges before opening the queue data directory.");
ABSL_FLAG(bool, force_epoll, false, "Use epoll for the Helio proactor pool.");
// Accepted for existing queue flagfiles.
ABSL_FLAG(string, cluster_mode, "raft", "Queue mode (raft).");
ABSL_FLAG(string, raft_role, "queue", "Queue role (queue).");
ABSL_FLAG(int32_t, port, 0, "Legacy Redis port setting, must be zero.");
ABSL_FLAG(uint32_t, memcached_port, 0, "Legacy Memcached port setting, must be zero.");

ABSL_FLAG(string, stream_listen, "", "Stream client loopback host:port.");
ABSL_FLAG(string, stream_nats_listen, "", "Optional NATS-compatible client loopback host:port.");
ABSL_FLAG(string, stream_nats_voters, "",
          "NATS client endpoints of all voters as id@host:port, advertised for leader failover.");
ABSL_FLAG(string, stream_voters, "",
          "Stream client endpoints as id@host:port, separated by commas.");
ABSL_FLAG(string, stream_queue_id, "", "Base64url queue UUID for the Stream partition.");
ABSL_FLAG(string, stream_admin_password, "", "Credential for Stream slot administration.");
ABSL_FLAG(string, stream_nats_mapping, "",
          "Queue subject mapping as source=destination using partition() and wildcard().");
ABSL_FLAG(bool, stream_nats_bucket_consumers, false,
          "Expose one durable WORKERS-<bucket> per mapped bucket and WORKERS for work.tasks.");
ABSL_FLAG(string, locktag_prefix, "", "Apply queue tag extraction only to keys with this prefix.");
ABSL_FLAG(string, locktag_delimiter, "",
          "Single delimiter for both ends of a queue tag; default {}.");
ABSL_FLAG(uint32_t, locktag_skip_n_end_delimiters, 0, "Closing tag delimiters to skip.");
ABSL_FLAG(uint32_t, stream_partition, 0, "First static Stream partition ID.");
ABSL_FLAG(uint32_t, stream_partitions, 1,
          "Number of consecutive Stream partitions, each an independent Raft group.");
ABSL_FLAG(uint32_t, stream_lease_ms, 30000, "Stream delivery lease in milliseconds.");
ABSL_FLAG(uint32_t, stream_max_inflight, 1024, "Maximum outstanding delivery leases.");
ABSL_FLAG(uint64_t, stream_max_log_bytes, 256 << 20, "Stream log admission budget in bytes.");
ABSL_FLAG(uint32_t, stream_publish_depth, 1,
          "Maximum in-flight publish-only batches per partition (1 to 4).");
ABSL_FLAG(uint32_t, stream_enqueue_receipt_ms, 0, "Retention time for Stream enqueue receipts.");
ABSL_FLAG(uint32_t, stream_ack_receipt_ms, 0, "Retention time for Stream ACK receipts.");
ABSL_FLAG(uint32_t, stream_max_enqueue_receipts, 0, "Maximum retained Stream enqueue receipts.");
ABSL_FLAG(uint32_t, stream_max_ack_receipts, 0,
          "Stream ACK receipts and live message reservations.");
ABSL_FLAG(uint32_t, stream_max_attempts, 5, "Stream delivery attempts before a message fails.");
ABSL_FLAG(std::vector<std::string>, stream_retry_backoff_ms, {},
          "Stream redelivery delays by attempt in milliseconds; the last value repeats.");
ABSL_FLAG(uint32_t, stream_failed_retention_ms, 0, "Retention time for Failed Stream messages.");
ABSL_FLAG(uint32_t, stream_max_failed, 0, "Maximum retained Failed Stream messages.");

namespace {
std::optional<stream::RetryPolicy> StreamRetryPolicy() {
  stream::RetryPolicy policy{GetFlag(FLAGS_stream_max_attempts),
                             {},
                             GetFlag(FLAGS_stream_failed_retention_ms),
                             GetFlag(FLAGS_stream_max_failed)};
  for (const auto& value : GetFlag(FLAGS_stream_retry_backoff_ms)) {
    uint32_t ms;
    if (!absl::SimpleAtoi(value, &ms))
      return std::nullopt;
    policy.backoff_ms.push_back(ms);
  }
  return policy;
}
}  // namespace

int main(int argc, char* argv[]) {
  absl::SetProgramUsageMessage(
      "Persistent Raft work queues with Stream and NATS listeners.\n"
      "Usage: streamd [FLAGS]");
  absl::FlagsUsageConfig usage;
  usage.version_string = [] { return absl::StrCat("streamd ", kGitTag, "-", kGitSha, "\n"); };
  absl::SetFlagsUsageConfig(usage);
  MainInitGuard guard(&argc, &argv);
  ParseFlagsFromEnv();
  if (GetFlag(FLAGS_cluster_mode) != "raft" || GetFlag(FLAGS_raft_role) != "queue" ||
      GetFlag(FLAGS_port) != 0 || GetFlag(FLAGS_memcached_port) != 0) {
    LOG(ERROR) << "streamd serves Raft queues on the Stream and NATS endpoints";
    return 1;
  }
  signal(SIGHUP, SIG_IGN);
  const auto dir = GetFlag(FLAGS_dir);
  const auto user = GetFlag(FLAGS_user);
  if (!user.empty() && !DropPrivilegesToUser(user, dir))
    return 1;
  string credential = GetFlag(FLAGS_requirepass);
  if (credential.empty()) {
    auto* password = getenv("STREAMD_PASSWORD");
    if (!password)
      password = getenv("DFLY_PASSWORD");
    if (password)
      credential = password;
  }
  LockTagOptions tags;
  tags.prefix = GetFlag(FLAGS_locktag_prefix);
  tags.skip_n_end_delimiters = GetFlag(FLAGS_locktag_skip_n_end_delimiters);
  auto delimiter = GetFlag(FLAGS_locktag_delimiter);
  if (delimiter.size() > 1 || tags.prefix.size() > stream::kMaxSubject) {
    LOG(ERROR) << "Invalid queue tag prefix or delimiter";
    return 1;
  }
  if (!delimiter.empty())
    tags.open_locktag = tags.close_locktag = delimiter.front();
  auto retry = StreamRetryPolicy();
  if (!retry) {
    LOG(ERROR) << "Invalid --stream_retry_backoff_ms";
    return 1;
  }
  // Keep the queue allocator used before the standalone executable split.
  mi_option_set_enabled_default(mi_option_show_errors, true);
  mi_option_set_default(mi_option_purge_delay, 0);
  unique_ptr<util::ProactorPool> pool(GetFlag(FLAGS_force_epoll) ? util::fb2::Pool::Epoll()
                                                                 : util::fb2::Pool::IOUring(1024));
  pool->Run();
  util::AcceptServer acceptor(pool.get());
  auto status = stream::RunQueue(
      {dir.empty() ? "." : dir,
       GetFlag(FLAGS_raft_cluster_id),
       GetFlag(FLAGS_raft_node_id),
       GetFlag(FLAGS_raft_listen),
       GetFlag(FLAGS_raft_quorum_voters),
       GetFlag(FLAGS_stream_listen),
       GetFlag(FLAGS_stream_voters),
       GetFlag(FLAGS_stream_queue_id),
       GetFlag(FLAGS_stream_partition),
       GetFlag(FLAGS_stream_lease_ms),
       GetFlag(FLAGS_stream_max_inflight),
       GetFlag(FLAGS_stream_max_log_bytes),
       credential,
       GetFlag(FLAGS_stream_nats_listen),
       GetFlag(FLAGS_stream_nats_voters),
       {GetFlag(FLAGS_stream_enqueue_receipt_ms), GetFlag(FLAGS_stream_ack_receipt_ms),
        GetFlag(FLAGS_stream_max_enqueue_receipts), GetFlag(FLAGS_stream_max_ack_receipts)},
       *retry,
       GetFlag(FLAGS_stream_partitions),
       GetFlag(FLAGS_stream_nats_mapping),
       GetFlag(FLAGS_stream_admin_password),
       GetFlag(FLAGS_stream_nats_bucket_consumers),
       std::move(tags),
       GetFlag(FLAGS_stream_publish_depth)},
      pool.get(), &acceptor);
  pool->Stop();
  if (!status.ok())
    LOG(ERROR) << status;
  return status.ok() ? 0 : 1;
}
