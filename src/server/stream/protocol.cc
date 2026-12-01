// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/protocol.h"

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

optional<Request> ParseRequest(Op op, string_view payload) {
  Reader reader(payload);
  Request request{};
  request.op = op;
  if (!reader.Identifier(&request.resource.queue) || !reader.Number(&request.resource.partition))
    return nullopt;
  switch (op) {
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
      break;
    case Op::kAck:
    case Op::kNack:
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
