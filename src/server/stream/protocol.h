// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <array>
#include <concepts>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace dfly::stream {

using Id = std::array<uint8_t, 16>;

inline constexpr std::string_view kPreface = "DFLYSTRM";
inline constexpr size_t kFrameHeaderSize = 16;
inline constexpr uint32_t kMinFrame = 1024;
inline constexpr uint32_t kMaxFrame = 4 << 20;
inline constexpr uint32_t kMaxMessage = 1 << 20;
inline constexpr uint32_t kMaxWaitMs = 5000;
inline constexpr uint16_t kMaxBatch = 128;

inline constexpr uint16_t kSlotCount = 16384;
inline constexpr uint16_t kMaxSubject = 512;

// A pull may address the aggregate worker, a logical bucket, or just unmapped work.
inline constexpr uint32_t kAllBuckets = UINT32_MAX;
inline constexpr uint32_t kUnmappedBucket = UINT32_MAX - 1;

enum class Op : uint16_t {
  kHello = 1,
  kAuth,
  kInfo,
  kEnqueue,
  kTake,
  kAck,
  kNack,
  kFailed,
  kEnqueueKey,
  kForwardNats,
  kMoveSlot,

  // In-process only, used by the NATS adapter for +WPI. Never parsed from the wire.
  kTouch = 0x100,
  kGetMessage,
  kStreamInfo,
  kConsumerInfo,
};
enum class Code : uint16_t {
  kOk = 0,
  kBadRequest = 1,
  kUnsupportedVersion = 2,
  kUnauthenticated = 3,
  kUnknownPartition = 5,
  kNotLeader = 6,
  kUnavailable = 7,
  kQueueFull = 8,
  kOutcomeUnknown = 9,
  kIdempotencyConflict = 10,
  kStaleToken = 11,
  kTokenAlreadySettled = 12,
  kOutOfRange = 13,
  kResponseTooSmall = 14,
  kBusy = 15,
  kMoved = 16,
  kTryAgain = 17,
};

struct Resource {
  Id queue{};
  uint32_t partition = 0;
  bool operator==(const Resource&) const = default;
};

class Reader {
 public:
  explicit Reader(std::string_view input) : input_(input) {
  }

  template <std::unsigned_integral T> bool Number(T* output) {
    if (input_.size() < sizeof(T))
      return false;
    *output = 0;
    for (unsigned char byte : input_.substr(0, sizeof(T)))
      *output = T((*output << 8) | byte);
    input_.remove_prefix(sizeof(T));
    return true;
  }

  bool Bytes(size_t length, std::string_view* output);
  bool Identifier(Id* output);
  bool String(std::string_view* output);
  bool Blob(std::string_view* output);

  std::string_view remaining() const {
    return input_;
  }

 private:
  std::string_view input_;
};

template <std::unsigned_integral T> void Put(T value, std::string* output) {
  for (size_t i = sizeof(T); i > 0; --i)
    output->push_back(static_cast<char>(value >> ((i - 1) * 8)));
}

void PutId(const Id& value, std::string* output);
void PutString(std::string_view value, std::string* output);
void PutBlob(std::string_view value, std::string* output);

struct Header {
  uint32_t length;
  Op op;
  uint64_t correlation;
};

// Parse only a complete request header. Its length excludes the first four bytes.
std::optional<Header> ParseHeader(std::string_view bytes, uint32_t limit);
std::string EncodeResponse(Header request, std::string payload);
std::string StatusPayload(Code code);
std::string ErrorPayload(Code code, std::string_view message);

// One committed partition observation, or the sum across one queue.
struct NatsState {
  uint64_t messages = 0, bytes = 0, leased = 0, first = 0, last = 0;
  void Encode(std::string* out) const;
  bool Decode(Reader* reader);
  void Include(const NatsState& part);
};

struct Request {
  Op op;
  Resource resource;
  Id request_id{};
  std::vector<std::string> messages;
  std::vector<Id> tokens;
  uint16_t count = 0;
  uint32_t max_response_bytes = 0;
  uint32_t wait_ms = 0;

  // FAILED: first failure position to return, inclusive.
  uint64_t from = 0;

  // NACK variant and explicit delay, set only by the NATS adapter. 0 uses the retry backoff,
  // 1 delays by delay_ms and 2 moves the message straight to Failed.
  uint8_t nack_kind = 0;
  uint32_t delay_ms = 0;

  // The in-process NATS adapter requests delivery metadata; the Stream wire layout stays fixed.
  bool nats_metadata = false;
  bool partitioned_nats = false;

  // kSlotCount identifies an explicitly addressed legacy enqueue without slot metadata.
  uint16_t slot = kSlotCount;
  std::string subject;
  std::string routing_key;
  uint64_t generation = 0;
  uint32_t source = 0;
  uint32_t target = 0;
  uint32_t bucket = kAllBuckets;
};

// Payload of one authenticated, explicitly addressed NATS operation on a voter.
std::string EncodeForwardNats(const Request& request);
std::optional<Request> ParseRequest(Op op, std::string_view payload);

}  // namespace dfly::stream
