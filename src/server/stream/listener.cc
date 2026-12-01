// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/listener.h"

#include <folly/Singleton.h>
#include <folly/io/IOBuf.h>
#include <folly/io/async/AsyncIoUringSocket.h>
#include <folly/io/async/AsyncServerSocket.h>
#include <folly/io/async/IoUringBackend.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/net/NetOps.h>
#include <openssl/crypto.h>

#include <algorithm>
#include <deque>
#include <map>
#include <set>

#include "base/logging.h"
#include "server/stream/nats_session.h"

namespace dfly::stream {
using namespace std;

namespace {
constexpr uint16_t kMaxRequests = 4;
constexpr size_t kMaxConnections = 32;
constexpr size_t kOutputLimit = 2 * size_t(kMaxFrame) + 32;
constexpr uint32_t kSendTimeoutMs = 3000;

// Without a cap, send buffer autotuning absorbs several MiB per connection. Writes then finish
// at once and the send timeout never sees a peer that has stopped reading.
constexpr int kSendBufferBytes = 256 << 10;

folly::EventBase::Options Options() {
  folly::SingletonVault::singleton()->registrationComplete();
  return folly::EventBase::Options().setBackendFactory([] {
    folly::IoUringBackend::Options options;
    options.setCapacity(256).setMaxSubmit(128).setInitialProvidedBuffers(16U << 10, 128);
    return make_unique<folly::IoUringBackend>(std::move(options));
  });
}
}  // namespace

class Listener::Impl : public folly::AsyncServerSocket::AcceptCallback {
  struct Connection : folly::AsyncTransport::ReadCallback,
                      folly::AsyncTransport::WriteCallback,
                      enable_shared_from_this<Connection> {
    Connection(Impl* server, uint64_t id, folly::NetworkSocket fd)
        : server(server), id(id), socket(new folly::AsyncIoUringSocket(server->Loop(), fd)) {
      const int bytes = kSendBufferBytes;
      folly::netops::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &bytes, sizeof(bytes));
      socket->setSendTimeout(kSendTimeoutMs);
      if (server->nats_)
        nats.emplace(*server->nats_, server->credential_);
    }

    void getReadBuffer(void** bytes, size_t* size) override {
      *bytes = input_buffer.data();
      *size = input_buffer.size();
    }
    void readDataAvailable(size_t count) noexcept override {
      input.append(input_buffer.data(), count);
      Process();
    }
    void readEOF() noexcept override {
      Close();
    }
    void readErr(const folly::AsyncSocketException&) noexcept override {
      Close();
    }

    void Process() {
      auto self = shared_from_this();
      if (!socket || close_after_output)
        return;
      if (!nats && phase == Phase::kPreface) {
        if (input.size() < kPreface.size())
          return;
        if (!input.starts_with(kPreface))
          return Close();
        input.erase(0, kPreface.size());
        phase = Phase::kHello;
      }
      size_t consumed = 0;
      while (inflight.size() < kMaxRequests && output_bytes < kOutputLimit / 2) {
        string_view bytes(input);
        bytes.remove_prefix(consumed);
        if (nats) {
          auto action = nats->Next(bytes);
          if (action.consumed == 0 && !action.close_after_output)
            break;
          close_after_output = action.close_after_output;
          QueueOutput(0, std::move(action.output));
          if (!socket)
            return;
          if (close_after_output)
            break;
          if (action.work)
            DispatchNats(std::move(*action.work));
          if (!socket)
            return;
          consumed += action.consumed;
          continue;
        }
        if (bytes.size() < kFrameHeaderSize)
          break;
        auto header = ParseHeader(bytes, frame_limit);
        if (!header)
          return Close();
        size_t frame_size = header->length + 4;
        if (bytes.size() < frame_size)
          break;
        if (!inflight.insert(header->correlation).second)
          return Close();
        Dispatch(*header, bytes.substr(kFrameHeaderSize, frame_size - kFrameHeaderSize));
        if (!socket)
          return;
        consumed += frame_size;
      }
      input.erase(0, consumed);
      if (input.size() > kMaxFrame + input_buffer.size())
        return Close();
      auto* callback =
          !close_after_output && inflight.size() < kMaxRequests && output_bytes < kOutputLimit / 2
              ? this
              : nullptr;
      if (socket->getReadCallback() != callback)
        socket->setReadCB(callback);
    }

    void DispatchNats(NatsSession::Work work) {
      const uint64_t correlation = ++last_nats_request;
      inflight.insert(correlation);
      weak_ptr<Connection> weak = shared_from_this();
      if (!server->handler_(std::move(work.request), closed,
                            [weak, loop = server->Loop(), correlation,
                             reply = work.reply](string result) mutable {
                              loop->runInEventBaseThreadAlwaysEnqueue([weak, correlation,
                                                                       reply = std::move(reply),
                                                                       result = std::move(result)] {
                                if (auto conn = weak.lock();
                                    conn && conn->socket && !conn->close_after_output) {
                                  auto completion = conn->nats->Complete(reply, result);
                                  conn->close_after_output |= completion.close_after_output;
                                  conn->QueueOutput(correlation, std::move(completion.output));
                                  if (!conn->socket)
                                    return;
                                  if (conn->close_after_output && conn->output.empty() &&
                                      conn->writing_ids.empty())
                                    return conn->Close();
                                  conn->Process();
                                }
                              });
                            })) {
        QueueOutput(correlation, nats->Complete(work.reply, StatusPayload(Code::kBusy)).output);
      }
    }

    void Dispatch(Header header, string_view payload) {
      if (phase != Phase::kReady) {
        Handshake(header, payload);
        return;
      }
      if (header.op == Op::kMoveSlot && !admin)
        return ReplyTo(header, ErrorPayload(Code::kUnauthenticated,
                                            "Slot movement requires admin authentication"));
      auto request = ParseRequest(header.op, payload);
      if (!request)
        return ReplyTo(header, ErrorPayload(Code::kBadRequest, "Invalid Stream request"));
      if (request->op == Op::kTake || request->op == Op::kFailed)
        request->max_response_bytes = min<uint32_t>(request->max_response_bytes, frame_limit - 12);
      weak_ptr<Connection> weak = shared_from_this();
      if (!server->handler_(std::move(*request), closed,
                            [weak, loop = server->Loop(), header](string reply) {
                              loop->runInEventBaseThreadAlwaysEnqueue(
                                  [weak, header, reply = std::move(reply)]() mutable {
                                    if (auto conn = weak.lock(); conn && conn->socket)
                                      conn->ReplyTo(header, std::move(reply));
                                  });
                            })) {
        ReplyTo(header, ErrorPayload(Code::kBusy, "Partition admission is full"));
      }
    }

    void Handshake(Header header, string_view payload) {
      Reader reader(payload);
      if (phase == Phase::kHello && header.op == Op::kHello) {
        uint16_t count;
        if (!reader.Number(&count) || count == 0 || count > 32)
          return ReplyTo(header, ErrorPayload(Code::kBadRequest, "Invalid HELLO"));
        bool v1 = false;
        for (uint16_t i = 0; i < count; ++i) {
          uint16_t version;
          if (!reader.Number(&version))
            return ReplyTo(header, ErrorPayload(Code::kBadRequest, "Invalid HELLO versions"));
          v1 |= version == 1;
        }
        uint32_t limit;
        if (!reader.Number(&limit) || limit < kMinFrame || !reader.remaining().empty())
          return ReplyTo(header, ErrorPayload(Code::kBadRequest, "Invalid HELLO frame limit"));
        if (!v1)
          return ReplyTo(header, ErrorPayload(Code::kUnsupportedVersion, "Stream v1 required"));
        frame_limit = min(limit, kMaxFrame);
        string response = StatusPayload(Code::kOk);
        Put<uint16_t>(1, &response);
        Put(frame_limit, &response);
        Put(kMaxRequests, &response);
        Put(kMaxWaitMs, &response);
        phase = Phase::kAuth;
        return ReplyTo(header, std::move(response));
      }
      if (phase == Phase::kAuth && header.op == Op::kAuth) {
        string_view user, credential;
        if (reader.String(&user) && reader.Blob(&credential) && reader.remaining().empty() &&
            (user == "stream" || user == "admin")) {
          const auto& secret = user == "admin" ? server->admin_credential_ : server->credential_;
          if (!secret.empty() && credential.size() == secret.size() &&
              CRYPTO_memcmp(credential.data(), secret.data(), secret.size()) == 0) {
            admin = user == "admin";
            phase = Phase::kReady;
            return ReplyTo(header, StatusPayload(Code::kOk));
          }
        }
      }
      ReplyTo(header, ErrorPayload(Code::kUnauthenticated, "HELLO and AUTH are required"));
    }

    void ReplyTo(Header header, string payload) {
      if (payload.size() + kFrameHeaderSize - 4 > frame_limit)
        return Close();
      QueueOutput(header.correlation, EncodeResponse(header, std::move(payload)));
    }

    void QueueOutput(uint64_t correlation, string response) {
      if (response.empty()) {
        inflight.erase(correlation);
        return;
      }
      if (response.size() > kOutputLimit - output_bytes)
        return Close();
      output_bytes += response.size();
      output.emplace_back(correlation, std::move(response));
      ScheduleFlush();
    }

    void ScheduleFlush() {
      if (flush_scheduled || !writing_ids.empty() || output.empty())
        return;
      flush_scheduled = true;
      server->Loop()->runInEventBaseThreadAlwaysEnqueue([weak = weak_from_this()] {
        if (auto self = weak.lock(); self && self->socket)
          self->Flush();
      });
    }

    void Flush() {
      flush_scheduled = false;
      unique_ptr<folly::IOBuf> chain;
      for (const auto& [correlation, frame] : output) {
        auto buffer = folly::IOBuf::copyBuffer(frame);
        if (chain)
          chain->appendToChain(std::move(buffer));
        else
          chain = std::move(buffer);
        writing_ids.push_back(correlation);
        writing_bytes += frame.size();
      }
      output.clear();
      socket->writeChain(this, std::move(chain), folly::WriteFlags::NONE);
    }

    void writeSuccess() noexcept override {
      for (uint64_t correlation : writing_ids)
        inflight.erase(correlation);
      writing_ids.clear();
      output_bytes -= writing_bytes;
      writing_bytes = 0;
      if (close_after_output && output.empty())
        return Close();
      ScheduleFlush();
      Process();
    }
    void writeErr(size_t, const folly::AsyncSocketException& e) noexcept override {
      // A peer that stops reading is reset, so it learns about the drop at once.
      LOG(INFO) << "Closing Stream connection " << id << ": " << e.what();
      reset_on_close = true;
      Close();
    }

    void Close() {
      auto self = shared_from_this();
      auto closing = std::move(socket);
      if (!closing)
        return;
      closed->store(true, memory_order_release);
      closing->setReadCB(nullptr);
      if (reset_on_close)
        closing->closeWithReset();
      else
        closing->closeNow();
      server->connections_.erase(id);
    }

    enum class Phase { kPreface, kHello, kAuth, kReady };
    Impl* server;
    uint64_t id;
    folly::AsyncIoUringSocket::UniquePtr socket;
    shared_ptr<atomic_bool> closed = make_shared<atomic_bool>(false);
    Phase phase = Phase::kPreface;
    bool admin = false;
    uint32_t frame_limit = kMinFrame;
    array<char, 4096> input_buffer;
    string input;
    set<uint64_t> inflight;
    deque<pair<uint64_t, string>> output;
    vector<uint64_t> writing_ids;
    size_t output_bytes = 0;
    size_t writing_bytes = 0;
    bool flush_scheduled = false;
    bool close_after_output = false;
    bool reset_on_close = false;
    uint64_t last_nats_request = 0;
    optional<NatsSession> nats;
  };

 public:
  Impl(string credential, Handler handler, optional<NatsConfig> nats, string admin_credential = {})
      : credential_(std::move(credential)),
        admin_credential_(std::move(admin_credential)),
        handler_(std::move(handler)),
        nats_(std::move(nats)) {
  }

  folly::EventBase* Loop() {
    return thread_.getEventBase();
  }

  error_code Listen(const string& host, uint16_t port) {
    error_code error;
    Loop()->runInEventBaseThreadAndWait([&] {
      try {
        port_ = port;
        socket_ = folly::AsyncServerSocket::newSocket(Loop());
        socket_->bind(folly::SocketAddress(host, port));
        socket_->listen(64);
        socket_->addAcceptCallback(this, Loop());
        socket_->startAccepting();
      } catch (const folly::AsyncSocketException& e) {
        error = e.getErrno() ? error_code(e.getErrno(), generic_category())
                             : make_error_code(errc::address_not_available);
      }
    });
    return error;
  }

  void Stop() {
    Loop()->runInEventBaseThreadAndWait([&] {
      socket_.reset();
      while (!connections_.empty())
        connections_.begin()->second->Close();
    });
  }

 private:
  void connectionAccepted(folly::NetworkSocket fd, const folly::SocketAddress&,
                          folly::AsyncServerSocket::AcceptCallback::AcceptInfo) noexcept override {
    auto connection = make_shared<Connection>(this, ++next_id_, fd);
    connections_.emplace(next_id_, connection);
    if (connections_.size() > kMaxConnections)
      connection->Close();
    else {
      if (connection->nats)
        connection->QueueOutput(0, connection->nats->ConnectInfo(port_));
      connection->socket->setReadCB(connection.get());
    }
  }
  void acceptError(const exception&) noexcept override {
  }

  const string credential_;
  const string admin_credential_;
  Handler handler_;
  optional<NatsConfig> nats_;
  folly::ScopedEventBaseThread thread_{Options(), nullptr, "stream-listen-uring"};
  shared_ptr<folly::AsyncServerSocket> socket_;
  map<uint64_t, shared_ptr<Connection>> connections_;
  uint64_t next_id_ = 0;
  uint16_t port_ = 0;
};

Listener::Listener(string credential, Handler handler, string admin_credential)
    : impl_(make_unique<Impl>(std::move(credential), std::move(handler), nullopt,
                              std::move(admin_credential))) {
}

Listener::Listener(string credential, Handler handler, const NatsConfig& nats)
    : impl_(make_unique<Impl>(std::move(credential), std::move(handler), nats)) {
}

Listener::~Listener() {
  Stop();
}

error_code Listener::Listen(const string& host, uint16_t port) {
  return impl_->Listen(host, port);
}

void Listener::Stop() {
  impl_->Stop();
}

}  // namespace dfly::stream
