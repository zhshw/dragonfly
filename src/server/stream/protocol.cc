// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/protocol.h"

#include <algorithm>
#include <cstring>

namespace dfly::stream {
using namespace std;

bool Reader::Bytes(size_t length, string_view* output) {
  if (length > input_.size())
    return false;
  *output = input_.substr(0, length);
  input_.remove_prefix(length);
  return true;
}

bool Reader::Identifier(Id* output) {
  string_view bytes;
  if (!Bytes(output->size(), &bytes))
    return false;
  memcpy(output->data(), bytes.data(), bytes.size());
  return true;
}

bool Reader::String(string_view* output) {
  uint16_t length;
  return Number(&length) && Bytes(length, output);
}

bool Reader::Blob(string_view* output) {
  uint32_t length;
  return Number(&length) && Bytes(length, output);
}

void PutId(const Id& value, string* output) {
  output->append(reinterpret_cast<const char*>(value.data()), value.size());
}

void PutString(string_view value, string* output) {
  Put<uint16_t>(value.size(), output);
  output->append(value);
}

void PutBlob(string_view value, string* output) {
  Put<uint32_t>(value.size(), output);
  output->append(value);
}

optional<Header> ParseHeader(string_view bytes, uint32_t limit) {
  Reader reader(bytes);
  Header header;
  uint16_t op, flags;
  if (!reader.Number(&header.length) || header.length < kFrameHeaderSize - 4 ||
      header.length > limit || !reader.Number(&op) || !reader.Number(&flags) || flags != 0 ||
      !reader.Number(&header.correlation) || header.correlation == 0) {
    return nullopt;
  }
  header.op = static_cast<Op>(op);
  return header;
}

string EncodeResponse(Header request, string payload) {
  string frame;
  frame.reserve(kFrameHeaderSize + payload.size());
  Put<uint32_t>(kFrameHeaderSize - 4 + payload.size(), &frame);
  Put<uint16_t>(static_cast<uint16_t>(request.op), &frame);
  Put<uint16_t>(1, &frame);
  Put(request.correlation, &frame);
  frame.append(payload);
  return frame;
}

string StatusPayload(Code code) {
  string output;
  Put<uint16_t>(static_cast<uint16_t>(code), &output);
  return output;
}

string ErrorPayload(Code code, string_view message) {
  string output = StatusPayload(code);
  PutString(message, &output);
  return output;
}

void NatsState::Encode(string* out) const {
  Put(messages, out);
  Put(bytes, out);
  Put(leased, out);
  Put(first, out);
  Put(last, out);
}

bool NatsState::Decode(Reader* reader) {
  return reader->Number(&messages) && reader->Number(&bytes) && reader->Number(&leased) &&
         leased <= messages && reader->Number(&first) && reader->Number(&last) &&
         reader->remaining().empty();
}

void NatsState::Include(const NatsState& part) {
  messages += part.messages;
  bytes += part.bytes;
  leased += part.leased;
  if (part.first && (!first || first > part.first))
    first = part.first;
  last = max(last, part.last);
}

string EncodeForwardNats(const Request& request) {
  string out;
  PutId(request.resource.queue, &out);
  Put(request.resource.partition, &out);
  Put(static_cast<uint16_t>(request.op), &out);
  switch (request.op) {
    case Op::kEnqueue:
      Put(request.generation, &out);
      PutString(request.routing_key, &out);
      PutString(request.subject, &out);
      PutId(request.request_id, &out);
      Put(request.count, &out);
      for (const auto& body : request.messages)
        PutBlob(body, &out);
      break;
    case Op::kGetMessage:
      Put(request.from, &out);
      break;
    case Op::kStreamInfo:
    case Op::kConsumerInfo:
      Put(request.bucket, &out);
      break;
    case Op::kTake:
      Put(request.count, &out);
      Put(request.max_response_bytes, &out);
      Put(request.wait_ms, &out);
      if (request.bucket != kAllBuckets)
        Put(request.bucket, &out);
      break;
    default:
      Put(request.nack_kind, &out);
      Put(request.delay_ms, &out);
      Put(request.count, &out);
      for (const auto& token : request.tokens)
        PutId(token, &out);
      break;
  }
  return out;
}

optional<Request> ParseRequest(Op op, string_view payload) {
  Reader reader(payload);
  Request request{};
  request.op = op;
  if (!reader.Identifier(&request.resource.queue) || !reader.Number(&request.resource.partition))
    return nullopt;
  if (op == Op::kForwardNats) {
    uint16_t nested;
    if (!reader.Number(&nested))
      return nullopt;
    op = static_cast<Op>(nested);
    if (op != Op::kEnqueue && op != Op::kTake && op != Op::kTouch && op != Op::kAck &&
        op != Op::kNack && op != Op::kGetMessage && op != Op::kStreamInfo &&
        op != Op::kConsumerInfo)
      return nullopt;
    request.op = op;
    request.partitioned_nats = request.nats_metadata = true;
  }
  if (op == Op::kEnqueueKey || (op == Op::kEnqueue && request.partitioned_nats)) {
    string_view key, subject;
    if (!reader.Number(&request.generation) || request.generation == 0 || !reader.String(&key) ||
        key.size() > kMaxSubject ||
        (request.partitioned_nats && (!reader.String(&subject) || subject.size() > kMaxSubject)))
      return nullopt;
    if (request.partitioned_nats &&
        (subject.empty() || subject.front() == '.' || subject.back() == '.' ||
         subject.find("..") != subject.npos || !std::ranges::all_of(subject, [](unsigned char c) {
           return c >= '!' && c <= '~' && c != '*' && c != '>';
         })))
      return nullopt;
    request.routing_key = key;
    request.subject = subject;
    request.op = op = Op::kEnqueue;
  }
  switch (op) {
    case Op::kGetMessage:
      if (!request.partitioned_nats || !reader.Number(&request.from) || !request.from)
        return nullopt;
      break;
    case Op::kStreamInfo:
    case Op::kConsumerInfo:
      if (!request.partitioned_nats || !reader.Number(&request.bucket))
        return nullopt;
      break;
    case Op::kMoveSlot:
      if (!reader.Identifier(&request.request_id) || request.request_id == Id{} ||
          !reader.Number(&request.slot) || request.slot >= kSlotCount ||
          !reader.Number(&request.source) || !reader.Number(&request.target) ||
          request.source == request.target || !reader.Number(&request.generation) ||
          request.generation == 0 || request.generation == UINT64_MAX)
        return nullopt;
      break;
    case Op::kInfo:
      break;
    case Op::kEnqueue:
      if (!reader.Identifier(&request.request_id) || !reader.Number(&request.count) ||
          request.count == 0 || request.count > kMaxBatch) {
        return nullopt;
      }
      for (uint16_t i = 0; i < request.count; ++i) {
        string_view body;
        if (!reader.Blob(&body) || body.size() > kMaxMessage)
          return nullopt;
        request.messages.emplace_back(body);
      }
      break;
    case Op::kTake:
      if (!reader.Number(&request.count) || request.count == 0 || request.count > kMaxBatch ||
          !reader.Number(&request.max_response_bytes) || request.max_response_bytes < 4 ||
          !reader.Number(&request.wait_ms) || request.wait_ms > kMaxWaitMs) {
        return nullopt;
      }
      if (request.partitioned_nats && !reader.remaining().empty() &&
          !reader.Number(&request.bucket))
        return nullopt;
      break;
    case Op::kTouch:
      if (!request.partitioned_nats)
        return nullopt;
      [[fallthrough]];
    case Op::kAck:
    case Op::kNack:
      if (request.partitioned_nats &&
          (!reader.Number(&request.nack_kind) || request.nack_kind > 2 ||
           !reader.Number(&request.delay_ms) || request.delay_ms > 3600000))
        return nullopt;
      if (!reader.Number(&request.count) || request.count == 0 || request.count > kMaxBatch)
        return nullopt;
      request.tokens.resize(request.count);
      for (auto& token : request.tokens) {
        if (!reader.Identifier(&token))
          return nullopt;
      }
      break;
    case Op::kFailed:
      if (!reader.Number(&request.from) || !reader.Number(&request.count) || request.count == 0 ||
          request.count > kMaxBatch || !reader.Number(&request.max_response_bytes) ||
          request.max_response_bytes < 10) {
        return nullopt;
      }
      break;
    default:
      return nullopt;
  }
  return reader.remaining().empty() ? optional<Request>(std::move(request)) : nullopt;
}

}  // namespace dfly::stream
