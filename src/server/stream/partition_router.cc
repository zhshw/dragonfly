// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/partition_router.h"

extern "C" {
#include "redis/crc16.h"
}

#include <algorithm>
#include <chrono>
#include <list>

#include "server/lock_tag.h"
#include "util/fiber_socket_base.h"
#include "util/fibers/proactor_base.h"
#include "util/fibers/synchronization.h"

namespace dfly::stream {
using namespace std;
using namespace chrono;
namespace fb = util::fb2;
namespace raft = cluster::raft;

void PartitionSlots::Observe(const optional<PartitionLayout>& layout) {
  uint32_t count = 0;
  if (!layout) {
    if (!Managed())
      count = 1;
  } else if (layout->first == configured_.first && layout->count <= configured_.count &&
             layout->mapping == configured_.mapping && layout->tags == configured_.tags &&
             layout->bucket_consumers == configured_.bucket_consumers &&
             layout->max_inflight == configured_.max_inflight && Managed()) {
    count = layout->count;
  }
  count_.store(count, memory_order_release);
}

optional<PartitionLayout> PartitionSlots::Committed() const {
  uint32_t count = count_.load(memory_order_acquire);
  if (!count || !Managed())
    return nullopt;
  auto committed = configured_;
  committed.count = count;
  return committed;
}

uint16_t PartitionSlots::Slot(const Request& enqueue) const {
  string_view key = enqueue.routing_key;
  if (key.empty())
    key = {reinterpret_cast<const char*>(enqueue.request_id.data()), enqueue.request_id.size()};

  // All replicas must have the same committed tag configuration before admitting writes.
  const auto tag = configured_.tags.Tag(key);
  return crc16(tag.data(), tag.size()) & (kSlotCount - 1);
}

namespace {
using Socket = unique_ptr<util::FiberSocketBase>;
using Closed = shared_ptr<const atomic_bool>;
constexpr unsigned kPendingLimit = 256;
// The native listener accepts 32 connections. Each of the two other voters uses at most
// eight, leaving room for native clients and admin requests under sustained NATS load.
constexpr size_t kConnectionsPerPeer = 8;
constexpr auto kTimeout = seconds(6);

uint16_t Status(string_view result) {
  uint16_t code;
  return Reader(result).Number(&code) ? code : static_cast<uint16_t>(Code::kUnavailable);
}

using Deadline = steady_clock::time_point;

bool SetDeadline(util::FiberSocketBase* socket, Deadline deadline) {
  const auto remaining = ceil<milliseconds>(deadline - steady_clock::now());
  if (remaining.count() <= 0)
    return false;
  socket->set_timeout(remaining.count());
  return true;
}

void AppendFrame(Op op, uint64_t correlation, string_view payload, string* frame) {
  Put<uint32_t>(payload.size() + 12, frame);
  Put(static_cast<uint16_t>(op), frame);
  Put<uint16_t>(0, frame);
  Put(correlation, frame);
  frame->append(payload);
}

optional<string> ReadReply(util::FiberSocketBase* socket, Op op, Deadline deadline,
                           uint64_t* correlation) {
  char header[kFrameHeaderSize];
  if (!SetDeadline(socket, deadline))
    return nullopt;
  auto received = socket->Read(io::MutableBuffer(header));
  if (!received || *received != sizeof(header))
    return nullopt;
  Reader reader({header, sizeof(header)});
  uint32_t length;
  uint16_t response_op, flags;
  if (!reader.Number(&length) || length < 14 || length > kMaxFrame ||
      !reader.Number(&response_op) || response_op != static_cast<uint16_t>(op) ||
      !reader.Number(&flags) || flags != 1 || !reader.Number(correlation))
    return nullopt;
  string result(length - 12, '\0');
  if (!SetDeadline(socket, deadline))
    return nullopt;
  received = socket->Read({reinterpret_cast<uint8_t*>(result.data()), result.size()});
  if (!received || *received != result.size())
    return nullopt;
  return result;
}

optional<string> Exchange(util::FiberSocketBase* socket, Op op, string_view payload,
                          Deadline deadline) {
  string frame;
  AppendFrame(op, 1, payload, &frame);
  if (!SetDeadline(socket, deadline) || socket->Write(io::Buffer(frame)))
    return nullopt;
  uint64_t correlation;
  auto reply = ReadReply(socket, op, deadline, &correlation);
  return reply && correlation == 1 ? std::move(reply) : nullopt;
}

struct Channel {
  Socket socket;
  uint64_t next_correlation = 2;
  uint16_t max_requests = 1;
  uint32_t frame_limit = kMaxFrame;
};

bool Connect(const raft::QuorumEndpoint& address, string_view credential, Deadline deadline,
             Channel* channel) {
  auto* socket = &channel->socket;
  socket->reset(fb::ProactorBase::me()->CreateSocket());
  if (!SetDeadline(socket->get(), deadline))
    return false;
  boost::system::error_code error;
  auto ip = boost::asio::ip::make_address(address.host, error);
  if (error || (*socket)->Connect({ip, address.port}) || !SetDeadline(socket->get(), deadline) ||
      (*socket)->Write(io::Buffer(kPreface)))
    return false;
  string hello;
  Put<uint16_t>(1, &hello);
  Put<uint16_t>(1, &hello);
  Put(kMaxFrame, &hello);
  auto result = Exchange(socket->get(), Op::kHello, hello, deadline);
  if (!result || Status(*result) != 0)
    return false;
  Reader advertised(*result);
  uint16_t status, version;
  if (!advertised.Number(&status) || !advertised.Number(&version) || version != 1 ||
      !advertised.Number(&channel->frame_limit) || channel->frame_limit < kMinFrame ||
      !advertised.Number(&channel->max_requests) || channel->max_requests == 0)
    return false;
  string auth;
  PutString("stream", &auth);
  PutBlob(credential, &auth);
  result = Exchange(socket->get(), Op::kAuth, auth, deadline);
  return result && Status(*result) == 0;
}

}  // namespace

class PartitionRouter::Impl {
 public:
  Impl(Resource first, uint32_t count, int32_t node, const PartitionSlots& slots,
       raft::VoterConnections addresses, string credential, fb::ProactorBase* owner,
       fb::EventCount* changed, Leader leader, Listener::Handler local)
      : first_(first),
        count_(count),
        node_(node),
        slots_(slots),
        addresses_(std::move(addresses)),
        credential_(std::move(credential)),
        owner_(owner),
        changed_(changed),
        leader_(std::move(leader)),
        local_(std::move(local)) {
  }

  bool Submit(Request request, Closed closed, Listener::Reply reply) {
    if (request.op == Op::kEnqueue) {
      request.slot = slots_.Slot(request);
    }

    if (active_.fetch_add(1) >= kPendingLimit) {
      --active_;
      return false;
    }
    pending_->Add();
    owner_->Dispatch([this, request = std::move(request), closed = std::move(closed),
                      reply = std::move(reply)]() mutable {
      if (!closed->load()) {
        string result;
        const auto deadline = steady_clock::now() + kTimeout;
        changed_->await_until([&] { return slots_.Ready() || closed->load(); }, deadline);
        if (!slots_.Ready() || closed->load())
          result = ErrorPayload(Code::kUnavailable, "Queue routing layout is not ready");
        else if (request.op == Op::kTake)
          result = Fetch(request, closed);
        else if (request.op == Op::kStreamInfo || request.op == Op::kConsumerInfo)
          result = Describe(request, closed, deadline);
        else
          result = Route(request, closed, deadline);
        reply(std::move(result));
      }
      --active_;
      pending_->Dec();
    });
    return true;
  }

  void Drain() {
    pending_->Wait();
    owner_->Await([this] {
      for (auto& [id, peer] : peers_)
        for (auto& channel : peer.idle)
          channel.socket->Close();
      peers_.clear();
    });
  }

 private:
  string Route(Request& request, const Closed& closed, Deadline deadline) {
    auto backoff = milliseconds(5);
    for (;;) {
      if (request.op == Op::kEnqueue) {
        const auto route = slots_.Lookup(request.slot);
        request.resource.partition = route.partition;
        request.generation = route.generation;
      }
      auto key = changed_->prepareWait();
      string result = Call(request, deadline);
      const auto code = static_cast<Code>(Status(result));
      const bool before_append = code == Code::kNotLeader || code == Code::kUnavailable ||
                                 code == Code::kTryAgain || code == Code::kMoved;
      const bool read = request.op == Op::kGetMessage || request.op == Op::kStreamInfo ||
                        request.op == Op::kConsumerInfo;
      const bool retry = before_append ||
                         (code == Code::kOutcomeUnknown && (read || request.op == Op::kEnqueue)) ||
                         (read && code == Code::kBusy);
      if (!retry || closed->load() || steady_clock::now() >= deadline)
        return result;
      changed_->wait_until(key.epoch(), min(deadline, steady_clock::now() + backoff));
      backoff = min(backoff * 2, milliseconds(100));
    }
  }

  string Call(const Request& request, steady_clock::time_point deadline) {
    if (steady_clock::now() >= deadline)
      return ErrorPayload(Code::kUnavailable, "Partition deadline expired before dispatch");
    auto id = leader_(request.resource.partition);
    if (id == node_) {
      struct Response {
        fb::Done ready;
        string data;
      };
      auto response = make_shared<Response>();
      auto cancelled = make_shared<atomic_bool>(false);
      if (!local_(request, cancelled, [response](string value) {
            response->data = std::move(value);
            response->ready.Notify();
          }))
        return ErrorPayload(Code::kBusy, "Partition admission is full");
      if (response->ready.WaitFor(
              max(steady_clock::duration::zero(), deadline - steady_clock::now())))
        return std::move(response->data);
      cancelled->store(true);
      return ErrorPayload(Code::kOutcomeUnknown, "Partition request timed out");
    }
    auto peer = addresses_.find(id);
    if (peer == addresses_.end())
      return ErrorPayload(Code::kUnavailable, "Partition leader is not known");
    auto& pool = peers_[id];
    auto call = make_shared<Forward>();
    call->payload = EncodeForwardNats(request);
    if (call->payload.size() > kMaxFrame - 12)
      return ErrorPayload(Code::kBadRequest, "Forwarded request exceeds frame limit");
    call->deadline = deadline;
    call->reads_body =
        request.op == Op::kTake || request.op == Op::kGetMessage || request.op == Op::kFailed;
    auto queued = pool.waiting.insert(pool.waiting.end(), call);
    if (pool.workers < kConnectionsPerPeer) {
      ++pool.workers;
      pending_->Add();
      owner_->Dispatch([this, &pool, endpoint = peer->second] {
        while (!pool.waiting.empty())
          ForwardBatch(endpoint, pool);
        --pool.workers;
        pending_->Dec();
      });
    }
    if (!call->ready.WaitFor(max(steady_clock::duration::zero(), deadline - steady_clock::now()))) {
      if (call->dispatched)
        return ErrorPayload(Code::kOutcomeUnknown, "Forwarded request timed out");
      pool.waiting.erase(queued);
      return ErrorPayload(Code::kBusy, "Partition connection deadline expired");
    }
    return std::move(*call->result);
  }

  struct Forward {
    string payload;
    Deadline deadline;
    bool reads_body = false;
    bool dispatched = false;
    optional<string> result;
    fb::Done ready;

    void Complete(string value) {
      result = std::move(value);
      ready.Notify();
    }
  };

  struct PeerPool {
    vector<Channel> idle;
    size_t workers = 0;
    list<shared_ptr<Forward>> waiting;
  };

  void ForwardBatch(const raft::QuorumEndpoint& peer, PeerPool& pool) {
    Channel channel;
    auto first = pool.waiting.front();
    pool.waiting.pop_front();
    first->dispatched = true;
    if (pool.idle.empty()) {
      if (!Connect(peer, credential_, first->deadline, &channel)) {
        if (channel.socket)
          channel.socket->Close();
        first->Complete(ErrorPayload(Code::kUnavailable, "Could not connect to partition leader"));
        return;
      }
    } else {
      channel = std::move(pool.idle.back());
      pool.idle.pop_back();
    }

    // Collect requests already waiting for this peer without delaying the first write.
    // One body-bearing response plus small receipts fits the native listener output budget.
    vector<shared_ptr<Forward>> calls;
    string frames;
    bool reads_body = false;
    Deadline write_deadline = Deadline::max();
    Deadline read_deadline = Deadline::min();
    const uint64_t first_id = channel.next_correlation;
    auto append = [&](const shared_ptr<Forward>& call) {
      calls.push_back(call);
      AppendFrame(Op::kForwardNats, channel.next_correlation++, call->payload, &frames);
      write_deadline = min(write_deadline, call->deadline);
      read_deadline = max(read_deadline, call->deadline);
      reads_body |= call->reads_body;
    };
    if (first->payload.size() + 12 > channel.frame_limit) {
      first->Complete(
          ErrorPayload(Code::kBadRequest, "Forwarded request exceeds peer frame limit"));
    } else if (steady_clock::now() >= first->deadline) {
      first->Complete(ErrorPayload(Code::kBusy, "Partition deadline expired before dispatch"));
    } else {
      append(first);
    }
    while (!pool.waiting.empty() && calls.size() < channel.max_requests) {
      auto call = pool.waiting.front();
      if (steady_clock::now() >= call->deadline || (reads_body && call->reads_body) ||
          frames.size() + kFrameHeaderSize + call->payload.size() >
              min(kMaxFrame, channel.frame_limit))
        break;
      pool.waiting.pop_front();
      call->dispatched = true;
      append(call);
    }
    bool ok = true;
    if (!calls.empty() && !SetDeadline(channel.socket.get(), write_deadline)) {
      for (auto& call : calls)
        call->Complete(ErrorPayload(Code::kBusy, "Partition deadline expired before dispatch"));
      pool.idle.push_back(std::move(channel));
      return;
    }
    if (!calls.empty())
      ok = !channel.socket->Write(io::Buffer(frames));
    for (size_t i = 0; ok && i < calls.size(); ++i) {
      uint64_t id = 0;
      auto reply = ReadReply(channel.socket.get(), Op::kForwardNats, read_deadline, &id);
      const uint64_t index = id - first_id;
      ok = reply && index < calls.size() && !calls[index]->result;
      if (ok)
        calls[index]->Complete(std::move(*reply));
    }
    if (ok) {
      pool.idle.push_back(std::move(channel));
    } else {
      channel.socket->Close();
      for (auto& call : calls) {
        if (!call->result)
          call->Complete(ErrorPayload(Code::kOutcomeUnknown, "Forward interrupted"));
      }
    }
  }

  string Describe(Request request, const Closed& closed, Deadline deadline) {
    NatsState total;
    for (uint32_t i = 0; i < count_; ++i) {
      request.resource.partition = first_.partition + i;
      auto response = Route(request, closed, deadline);
      Reader reader(response);
      uint16_t code;
      NatsState part;
      if (!reader.Number(&code) || code || !part.Decode(&reader))
        return ErrorPayload(Code::kUnavailable, "Queue statistics unavailable");
      total.Include(part);
    }
    auto response = StatusPayload(Code::kOk);
    total.Encode(&response);
    return response;
  }

  string Fetch(Request request, const Closed& closed) {
    const auto deadline = steady_clock::now() + milliseconds(request.wait_ms);
    // No-wait still permits one network/commit round. All groups share its deadline.
    const auto call_deadline = request.wait_ms ? deadline : steady_clock::now() + kTimeout;
    const uint16_t limit = request.count;
    const uint32_t budget = request.max_response_bytes;
    request.wait_ms = 0;
    uint32_t start = next_++ % count_;
    string items;
    uint16_t total = 0;
    do {
      auto key = changed_->prepareWait();
      auto wake = deadline;
      string error;
      for (uint32_t i = 0; i < count_ && !closed->load() && total < limit; ++i) {
        if (steady_clock::now() >= call_deadline)
          break;
        request.resource.partition = first_.partition + (start + i) % count_;
        request.count = limit - total;
        request.max_response_bytes = budget - items.size();
        auto result = Call(request, call_deadline);
        Reader data(result);
        uint16_t code = 0, count;
        if (!data.Number(&code) || code) {
          if (code != static_cast<uint16_t>(Code::kResponseTooSmall) || total == 0)
            error = result;
          if (code == static_cast<uint16_t>(Code::kOutcomeUnknown)) {
            if (total == 0)
              return result;
            break;
          }
          continue;
        }
        if (!data.Number(&count) || count > request.count) {
          error = ErrorPayload(Code::kUnavailable, "Invalid partition pull response");
          break;
        }
        if (count == 0) {
          uint32_t delay;
          if (data.Number(&delay))
            wake = min(wake, steady_clock::now() + milliseconds(max(delay, 1u)));
          continue;
        }
        if (data.remaining().size() > request.max_response_bytes - 4) {
          error = ErrorPayload(Code::kUnavailable, "Oversized partition pull response");
          break;
        }
        items.append(data.remaining());
        total += count;
      }
      // The key was registered before the probes. On an ordinary long-poll expiry
      // return the empty result already observed instead of dispatching an expired RPC.
      if (!total && !closed->load() && steady_clock::now() < deadline) {
        if (!error.empty())
          wake = min(wake, steady_clock::now() + milliseconds(100));
        changed_->wait_until(key.epoch(), wake);
      }
      if (total || closed->load() || steady_clock::now() >= deadline) {
        if (!total && !error.empty())
          return error;
        break;
      }
      start = (start + 1) % count_;
    } while (true);
    string response = StatusPayload(Code::kOk);
    Put(total, &response);
    response.append(items);
    return response;
  }

  Resource first_;
  uint32_t count_;
  int32_t node_;
  const PartitionSlots& slots_;
  raft::VoterConnections addresses_;
  string credential_;
  fb::ProactorBase* owner_;
  fb::EventCount* changed_;
  Leader leader_;
  Listener::Handler local_;
  atomic_uint active_{0};
  fb::BlockingCounter pending_{0};
  uint32_t next_ = 0;
  map<int32_t, PeerPool> peers_;
};

PartitionRouter::PartitionRouter(Resource first, uint32_t count, int32_t node,
                                 const PartitionSlots& slots, raft::VoterConnections addresses,
                                 string credential, fb::ProactorBase* owner,
                                 fb::EventCount* changed, Leader leader, Listener::Handler local)
    : impl_(make_unique<Impl>(first, count, node, slots, std::move(addresses),
                              std::move(credential), owner, changed, std::move(leader),
                              std::move(local))) {
}

PartitionRouter::~PartitionRouter() = default;

bool PartitionRouter::Submit(Request request, Closed closed, Listener::Reply reply) {
  return impl_->Submit(std::move(request), std::move(closed), std::move(reply));
}

void PartitionRouter::Drain() {
  impl_->Drain();
}

}  // namespace dfly::stream
