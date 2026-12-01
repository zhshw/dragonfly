// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <system_error>

#include "server/stream/protocol.h"

namespace dfly::stream {

struct NatsConfig;

class Listener {
 public:
  using Reply = std::function<void(std::string)>;
  using Handler = std::function<bool(Request, std::shared_ptr<const std::atomic_bool>, Reply)>;

  Listener(std::string credential, Handler handler, std::string admin_credential = {});
  Listener(std::string credential, Handler handler, const NatsConfig& nats);
  ~Listener();
  std::error_code Listen(const std::string& host, uint16_t port);
  void Stop();

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace dfly::stream
