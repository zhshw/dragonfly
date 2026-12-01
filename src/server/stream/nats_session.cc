// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/nats_session.h"

#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <openssl/crypto.h>
#include <openssl/rand.h>
#include <openssl/sha.h>

#include <algorithm>
#include <jsoncons/json.hpp>

#include "server/stream/queue_state.h"

namespace dfly::stream {
namespace {
using namespace std;
using Json = jsoncons::json;
using Action = NatsSession::Action;
constexpr size_t kMaxControlLine = 4096;
constexpr size_t kMaxSubscriptions = 64;
constexpr string_view kSubject = "work.tasks";
constexpr string_view kConsumerInfo = "$JS.API.CONSUMER.INFO.WORK.WORKERS";
constexpr string_view kPull = "$JS.API.CONSUMER.MSG.NEXT.WORK.WORKERS";
constexpr string_view kAckPrefix = "$JS.ACK._.DFLY.WORK.WORKERS.";
constexpr string_view kNoResponders = "NATS/1.0 503 No Responders\r\n\r\n";
constexpr string_view kNoMessages = "NATS/1.0 404 No Messages\r\n\r\n";
constexpr string_view kPullTimeout = "NATS/1.0 408 Request Timeout\r\n\r\n";

Action Reject(string_view reason) {
  Action result;
  result.output = absl::StrCat("-ERR '", reason, "'\r\n");
  result.close_after_output = true;
  return result;
}

vector<string_view> Words(string_view line) {
  vector<string_view> words;
  while (!line.empty()) {
    const auto end = line.find_first_of(" \t");
    words.push_back(line.substr(0, end));
    if (end == line.npos)
      break;
    auto next = line.find_first_not_of(" \t", end);
    if (next == line.npos)
      break;
    line.remove_prefix(next);
  }
  return words;
}

bool Token(string_view value) {
  return !value.empty() && value.size() <= 512 &&
         ranges::all_of(value, [](unsigned char c) { return c >= '!' && c <= '~'; });
}

bool Inbox(string_view value, bool wildcard = false) {
  if (wildcard && value.ends_with(".*"))
    value.remove_suffix(2);
  return value.starts_with("_INBOX.") && value.size() > 7 && Token(value) &&
         !value.ends_with('.') && value.find("..") == value.npos &&
         value.find_first_of("*>") == value.npos;
}

bool Matches(string_view pattern, string_view subject) {
  if (!pattern.ends_with(".*"))
    return pattern == subject;
  pattern.remove_suffix(1);
  return subject.starts_with(pattern) && subject.size() > pattern.size() &&
         subject.substr(pattern.size()).find('.') == subject.npos;
}

optional<Json> ParseObject(string_view text) {
  try {
    const auto opts = jsoncons::json_options().max_nesting_depth(16);
    Json object = Json::parse(text, opts);
    if (object.is_object())
      return object;
  } catch (const jsoncons::json_exception&) {
  }
  return nullopt;
}

template <typename T> optional<T> Field(const Json& object, const char* field, T default_value) {
  if (!object.contains(field))
    return default_value;
  const auto& value = object.at(field);
  if (!value.is<T>())
    return nullopt;
  return value.as<T>();
}

string ConsumerInfo(NatsConfig config) {
  return absl::StrCat(
      "{\"type\":\"io.nats.jetstream.api.v1.consumer_info_response\","
      "\"stream_name\":\"WORK\",\"name\":\"WORKERS\",\"config\":{\"durable_name\":\"WORKERS\","
      "\"deliver_policy\":\"all\",\"ack_policy\":\"explicit\",\"replay_policy\":\"instant\","
      "\"filter_subject\":\"work.tasks\",\"num_replicas\":3,\"max_ack_pending\":",
      config.max_inflight, ",\"max_deliver\":", config.max_deliver,
      ",\"ack_wait\":", uint64_t(config.lease_ms) * 1000000, "}}");
}

string ApiError(int code, int err_code, string_view description) {
  return absl::StrCat("{\"error\":{\"code\":", code, ",\"err_code\":", err_code,
                      ",\"description\":\"", description, "\"}}");
}

optional<string_view> MessageId(string_view headers) {
  string_view id;
  if (headers.empty())
    return id;
  if (!headers.starts_with("NATS/1.0\r\n") || !headers.ends_with("\r\n\r\n"))
    return nullopt;
  headers.remove_prefix(10);
  while (headers != "\r\n") {
    auto end = headers.find("\r\n");
    auto line = headers.substr(0, end);
    const size_t colon = line.find(':');
    if (end == headers.npos || colon == line.npos)
      return nullopt;
    const auto name = line.substr(0, colon);
    const auto value = absl::StripAsciiWhitespace(line.substr(colon + 1));
    if (absl::EqualsIgnoreCase(name, "Nats-Msg-Id") && id.empty() && Token(value)) {
      id = value;
    } else if (!absl::EqualsIgnoreCase(name, "Nats-Expected-Stream") || value != "WORK") {
      return nullopt;
    }
    headers.remove_prefix(end + 2);
  }
  return id;
}

// Maps a JetStream acknowledgement body onto a settle request. Returns false when unsupported.
bool AckKind(string_view body, Request* request) {
  if (body == "+ACK") {
    request->op = Op::kAck;
  } else if (body == "+WPI") {
    request->op = Op::kTouch;
  } else if (body == "+TERM" || body.starts_with("+TERM ")) {
    request->op = Op::kNack;
    request->nack_kind = static_cast<uint8_t>(NackKind::kTerminate);
  } else if (body == "-NAK") {
    request->op = Op::kNack;
  } else if (body.starts_with("-NAK ")) {
    auto object = ParseObject(body.substr(5));
    auto delay = object ? Field(*object, "delay", int64_t{0}) : nullopt;
    if (!delay)
      return false;
    request->op = Op::kNack;
    if (*delay > 0) {
      // Nanoseconds, rounded up to the millisecond and capped at the longest queue delay.
      const uint64_t ms = (uint64_t(*delay) + 999999) / 1000000;
      request->nack_kind = static_cast<uint8_t>(NackKind::kDelay);
      request->delay_ms = uint32_t(min<uint64_t>(ms, kMaxRetryDelayMs));
    }
  } else {
    return false;
  }
  return true;
}

bool PublishId(string_view value, Id* id) {
  if (value.empty())
    return RAND_bytes(id->data(), id->size()) == 1;
  const string key = absl::StrCat("nats.msg-id:", value);
  array<uint8_t, SHA256_DIGEST_LENGTH> hash;
  SHA256(reinterpret_cast<const uint8_t*>(key.data()), key.size(), hash.data());
  copy_n(hash.begin(), id->size(), id->begin());
  return true;
}
}  // namespace

NatsSession::NatsSession(NatsConfig config, string_view credential)
    : config_(config), credential_(credential) {
}

string NatsSession::ConnectInfo(uint16_t port) const {
  string urls;
  for (const auto& url : config_.connect_urls)
    absl::StrAppend(&urls, urls.empty() ? "" : ",", "\"", url, "\"");
  return absl::StrCat("INFO {\"server_id\":\"DRAGONFLY", port,
                      "\",\"server_name\":\"dragonfly-stream\",\"version\":\"2.11.0\",\"proto\":1,"
                      "\"auth_required\":true,\"jetstream\":true,\"headers\":true,\"max_payload\":",
                      kMaxMessage, urls.empty() ? "" : ",\"connect_urls\":[", urls,
                      urls.empty() ? "" : "]", "}\r\n");
}

NatsSession::Action NatsSession::Next(string_view input) {
  const size_t end = input.find("\r\n");
  if (end == input.npos)
    return input.size() > kMaxControlLine ? Reject("Maximum Control Line Exceeded") : Action{};
  if (end > kMaxControlLine)
    return Reject("Maximum Control Line Exceeded");
  const auto line = input.substr(0, end);
  auto words = Words(line);
  const bool headers = !words.empty() && words[0] == "HPUB";
  if (words.empty() || (!headers && words[0] != "PUB")) {
    auto action = Command(line);
    action.consumed = end + 2;
    return action;
  }
  if (!authenticated_)
    return Reject("Authorization Violation");
  const size_t min = headers ? 4 : 3;
  uint32_t size = 0, header_size = 0;
  if (words.size() < min || words.size() > min + 1 || !Token(words[1]) ||
      !absl::SimpleAtoi(words.back(), &size) || size > kMaxMessage ||
      (headers &&
       (!absl::SimpleAtoi(words[words.size() - 2], &header_size) || header_size > size))) {
    return Reject("Invalid Publish");
  }
  const auto inbox = words.size() == min + 1 ? words[2] : string_view{};
  if (!inbox.empty() && !Inbox(inbox))
    return Reject("Invalid Reply Subject");
  const auto payload = input.substr(end + 2);
  if (payload.size() < size + 2)
    return {};
  if (payload.substr(size, 2) != "\r\n")
    return Reject("Invalid Publish Terminator");
  auto action = Publish(words[1], inbox, payload.substr(0, header_size),
                        payload.substr(header_size, size - header_size));
  action.consumed = end + 2 + size + 2;
  if (verbose_ && !action.close_after_output)
    action.output.insert(0, "+OK\r\n");
  return action;
}

NatsSession::Action NatsSession::Command(string_view line) {
  if (line.starts_with("CONNECT ") && !authenticated_) {
    auto object = ParseObject(line.substr(8));
    if (!object)
      return Reject("Invalid CONNECT");
    auto user = Field(*object, "user", string{});
    auto password = Field(*object, "pass", string{});
    auto verbose = Field(*object, "verbose", false);
    if (!verbose || !user || *user != "stream" || !password ||
        password->size() != credential_.size() ||
        CRYPTO_memcmp(password->data(), credential_.data(), password->size()) != 0) {
      return Reject("Authorization Violation");
    }
    authenticated_ = true;
    verbose_ = *verbose;
    Action action;
    if (verbose_)
      action.output = "+OK\r\n";
    return action;
  }
  if (!authenticated_)
    return Reject("Authorization Violation");
  if (line == "PING") {
    Action action;
    action.output = "PONG\r\n";
    return action;
  }
  if (line == "PONG")
    return {};
  auto words = Words(line);
  if (words.size() == 3 && words[0] == "SUB" && Inbox(words[1], true) && Token(words[2])) {
    if (subs_.size() >= kMaxSubscriptions || subs_.contains(words[2]))
      return Reject("Subscription Limit or Duplicate SID");
    subs_.emplace(words[2], Subscription{string(words[1]), 0, nullopt});
  } else if ((words.size() == 2 || words.size() == 3) && words[0] == "UNSUB") {
    uint64_t limit = 0;
    if (words.size() == 3 && !absl::SimpleAtoi(words[2], &limit))
      return Reject("Invalid Unsubscribe Limit");
    if (auto it = subs_.find(words[1]); it != subs_.end()) {
      if (limit <= it->second.delivered)
        subs_.erase(it);
      else
        it->second.limit = limit;
    }
  } else {
    return Reject("Unknown Protocol Operation");
  }
  Action action;
  if (verbose_)
    action.output = "+OK\r\n";
  return action;
}

NatsSession::Action NatsSession::Publish(string_view subject, string_view inbox,
                                         string_view headers, string_view body) {
  Action action;
  Request request{};
  request.resource = config_.resource;
  request.nats_metadata = true;
  bool no_wait = false;
  if (subject == kSubject) {
    auto id = MessageId(headers);
    if (!id) {
      action.output = Deliver(inbox, ApiError(400, 10003, "Unsupported NATS header or stream"));
      return action;
    }
    if (!PublishId(*id, &request.request_id)) {
      action.output = Deliver(inbox, ApiError(503, 10008, "Could not generate message ID"));
      return action;
    }
    request.op = Op::kEnqueue;
    request.count = 1;
    request.messages.emplace_back(body);
  } else if (subject == kPull) {
    if (inbox.empty())
      return action;
    auto object = body.size() <= kMaxControlLine ? ParseObject(body) : nullopt;
    auto count = object ? Field(*object, "batch", uint16_t{1}) : nullopt;
    auto expires = object ? Field(*object, "expires", uint64_t{0}) : nullopt;
    auto immediate = object ? Field(*object, "no_wait", false) : nullopt;
    auto heartbeat = object ? Field(*object, "idle_heartbeat", uint64_t{0}) : nullopt;
    auto max_bytes = object ? Field(*object, "max_bytes", uint64_t{0}) : nullopt;
    if (!count || *count == 0 || *count > kMaxBatch || !expires || !immediate || !heartbeat ||
        *heartbeat != 0 || !max_bytes || *max_bytes != 0) {
      action.output = Deliver(inbox, {}, {}, "NATS/1.0 400 Unsupported Pull Request\r\n\r\n");
      return action;
    }
    request.op = Op::kTake;
    request.count = *count;
    request.max_response_bytes = kMaxFrame - 12;
    no_wait = *immediate || *expires == 0;
    request.wait_ms = no_wait ? 0 : min<uint64_t>(kMaxWaitMs, max<uint64_t>(1, *expires / 1000000));
  } else if (subject.starts_with(kAckPrefix)) {
    string raw;
    auto tail = subject.substr(subject.rfind('.') + 1);
    if (body.size() > kMaxControlLine || !AckKind(body, &request) ||
        tail.size() != 2 * Id{}.size() || !absl::HexStringToBytes(tail, &raw)) {
      action.output = Deliver(inbox, {}, {}, kNoResponders);
      return action;
    }
    Id token;
    copy(raw.begin(), raw.end(), token.begin());
    request.count = 1;
    request.tokens.push_back(token);
  } else {
    if (subject == kConsumerInfo) {
      action.output = Deliver(inbox, ConsumerInfo(config_));
    } else if (subject.starts_with("$JS.API.CONSUMER.INFO.")) {
      action.output = Deliver(inbox, ApiError(404, 10014, "consumer not found"));
    } else if (subject == "$JS.API.STREAM.INFO.WORK") {
      action.output = Deliver(
          inbox,
          "{\"type\":\"io.nats.jetstream.api.v1.stream_info_response\","
          "\"config\":{\"name\":\"WORK\",\"subjects\":[\"work.tasks\"],\"retention\":\"workqueue\","
          "\"storage\":\"file\",\"num_replicas\":3}}");
    } else if (subject.starts_with("$JS.API.STREAM.INFO.")) {
      action.output = Deliver(inbox, ApiError(404, 10059, "stream not found"));
    } else {
      action.output = Deliver(inbox, {}, {}, kNoResponders);
    }
    return action;
  }
  Reply reply{request.op, string(inbox), request.count, no_wait};
  action.work.emplace(Work{std::move(request), std::move(reply)});
  return action;
}

string NatsSession::Deliver(string_view inbox, string_view body, string_view reply,
                            string_view headers) {
  for (auto it = subs_.begin(); it != subs_.end(); ++it) {
    auto& sub = it->second;
    if (!Matches(sub.subject, inbox))
      continue;
    string frame;
    absl::StrAppend(&frame, headers.empty() ? "MSG " : "HMSG ", inbox, " ", it->first, " ");
    if (!reply.empty())
      absl::StrAppend(&frame, reply, " ");
    if (!headers.empty())
      absl::StrAppend(&frame, headers.size(), " ");
    absl::StrAppend(&frame, headers.size() + body.size(), "\r\n", headers, body, "\r\n");
    ++sub.delivered;
    if (sub.limit && sub.delivered >= *sub.limit)
      subs_.erase(it);
    return frame;
  }
  return {};
}

NatsSession::Completion NatsSession::Complete(const Reply& request, string_view result) {
  Reader reader(result);
  uint16_t code = static_cast<uint16_t>(Code::kUnavailable);
  const bool success = reader.Number(&code) && code == static_cast<uint16_t>(Code::kOk);
  if (!success && code == static_cast<uint16_t>(Code::kNotLeader)) {
    // JetStream's "not leader" error. The request was not appended and is safe to retry.
    Completion completion{{}, true};
    if (!request.inbox.empty()) {
      completion.output =
          request.op == Op::kEnqueue
              ? Deliver(request.inbox,
                        ApiError(500, 10009, "JetStream cluster can not handle request"))
              : Deliver(request.inbox, {}, {}, kNoResponders);
    }
    return completion;
  }
  return {Respond(request, success, code, &reader)};
}

string NatsSession::Respond(const Reply& request, bool success, uint16_t code, Reader* reader) {
  if (request.inbox.empty())
    return {};
  if (request.op == Op::kAck || request.op == Op::kNack || request.op == Op::kTouch) {
    uint16_t count, item;
    if (success && reader->Number(&count) && count == 1 && reader->Number(&item) && item == 0)
      return Deliver(request.inbox);

    // nats.go's AckSync treats status 503 as an error and marks any ordinary reply as success.
    return Deliver(request.inbox, {}, {}, kNoResponders);
  }
  if (request.op == Op::kTake) {
    return success ? PullReply(request, reader) : Deliver(request.inbox, {}, {}, kNoResponders);
  }
  uint16_t count;
  uint64_t sequence;
  uint8_t duplicate;
  if (success && reader->Number(&count) && count == 1 && reader->Number(&sequence) &&
      reader->Number(&duplicate)) {
    return Deliver(request.inbox, absl::StrCat("{\"stream\":\"WORK\",\"seq\":", sequence,
                                               ",\"duplicate\":", duplicate ? "true}" : "false}"));
  }
  switch (static_cast<Code>(code)) {
    case Code::kQueueFull:
      return Deliver(request.inbox, ApiError(503, 10047, "queue admission budget reached"));
    case Code::kIdempotencyConflict:
      return Deliver(request.inbox, ApiError(409, 10071, "message ID reused"));
    default:
      return Deliver(request.inbox, ApiError(503, 10008, "queue commit unavailable or unknown"));
  }
}

string NatsSession::PullReply(const Reply& request, Reader* reader) {
  uint16_t count;
  if (!reader->Number(&count) || count > request.count)
    return Deliver(request.inbox, {}, {}, kNoResponders);
  string frames;
  for (uint16_t i = 0; i < count; ++i) {
    uint64_t sequence, expires, delivery_sequence, enqueued_ms, pending;
    uint32_t attempt;
    Id token;
    string_view body;
    if (!reader->Number(&sequence) || !reader->Identifier(&token) || !reader->Number(&attempt) ||
        !reader->Number(&expires) || !reader->Blob(&body) || !reader->Number(&delivery_sequence) ||
        !reader->Number(&enqueued_ms) || !reader->Number(&pending)) {
      return Deliver(request.inbox, {}, {}, kNoResponders);
    }
    const auto hex = absl::BytesToHexString(
        string_view(reinterpret_cast<const char*>(token.data()), token.size()));
    const auto ack = absl::StrCat(kAckPrefix, attempt, ".", sequence, ".", delivery_sequence, ".",
                                  enqueued_ms * 1000000, ".", pending, ".", hex);
    frames.append(Deliver(request.inbox, body, ack));
  }
  if (count < request.count) {
    frames.append(
        Deliver(request.inbox, {}, {}, request.no_wait && count == 0 ? kNoMessages : kPullTimeout));
  }
  return frames;
}

}  // namespace dfly::stream
