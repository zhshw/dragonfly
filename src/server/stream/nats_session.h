// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <map>
#include <memory>

#include "server/stream/protocol.h"
#include "server/stream/subject_mapping.h"

namespace dfly::stream {

struct NatsConfig {
  Resource resource;
  uint32_t lease_ms;
  uint32_t max_inflight;

  // NATS host:port of every voter, advertised as connect_urls for leader failover.
  std::vector<std::string> connect_urls = {};

  // Delivery attempts before a message becomes Failed, reported as max_deliver.
  uint32_t max_deliver = 5;
  uint32_t partitions = 1;
  std::shared_ptr<const SubjectMapping> mapping = {};

  bool bucket_consumers = false;

  bool keyed_subjects = false;
  bool UsesSlots() const {
    return partitions > 1 || mapping || keyed_subjects;
  }
};

// Translates a small JetStream request surface into the same queue operations as Stream v1.
// Connection bytes and all session state belong to the listener's EventBase.
class NatsSession {
 public:
  struct Reply {
    Op op;
    std::string inbox;
    uint16_t count = 0;
    bool no_wait = false;
    uint32_t bucket = kAllBuckets;
  };

  struct Work {
    Request request;
    Reply reply;
  };

  struct Action {
    size_t consumed = 0;
    std::string output;
    std::optional<Work> work;
    bool close_after_output = false;
  };

  struct Completion {
    std::string output;

    // A follower replies, then closes so the client reconnects through connect_urls.
    bool close_after_output = false;
  };

  NatsSession(NatsConfig config, std::string_view credential);
  std::string ConnectInfo(uint16_t port) const;
  Action Next(std::string_view input);
  Completion Complete(const Reply& request, std::string_view result);

 private:
  struct Subscription {
    std::string subject;
    uint64_t delivered = 0;
    std::optional<uint64_t> limit;
  };

  Action Command(std::string_view line);
  Action Publish(std::string_view subject, std::string_view inbox, std::string_view headers,
                 std::string_view body);
  std::string Deliver(std::string_view inbox, std::string_view body = {},
                      std::string_view reply = {}, std::string_view headers = {},
                      std::string_view subject = {});
  std::string Respond(const Reply& request, bool success, uint16_t code, Reader* reader);
  std::string PullReply(const Reply& request, Reader* reader);

  NatsConfig config_;
  std::string_view credential_;
  std::map<std::string, Subscription, std::less<>> subs_;
  bool authenticated_ = false;
  bool verbose_ = false;
};

}  // namespace dfly::stream
