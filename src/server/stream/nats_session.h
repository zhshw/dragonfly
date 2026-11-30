// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <map>

#include "server/stream/protocol.h"

namespace dfly::stream {

struct NatsConfig {
  Resource resource;
  uint32_t lease_ms;
  uint32_t max_inflight;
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

  NatsSession(NatsConfig config, std::string_view credential);
  std::string ConnectInfo(uint16_t port) const;
  Action Next(std::string_view input);
  std::string Complete(const Reply& request, std::string_view result);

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
                      std::string_view reply = {}, std::string_view headers = {});
  std::string PullReply(const Reply& request, Reader* reader);

  NatsConfig config_;
  std::string_view credential_;
  std::map<std::string, Subscription, std::less<>> subs_;
  bool authenticated_ = false;
  bool verbose_ = false;
};

}  // namespace dfly::stream
