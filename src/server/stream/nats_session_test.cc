// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/nats_session.h"

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include "server/stream/queue_state.h"

namespace dfly::stream {
namespace {
using namespace std;
constexpr string_view kConnect = "CONNECT {\"user\":\"stream\",\"pass\":\"secret\"}\r\n";

TEST(NatsSessionTest, FragmentedConnectionAndBadCredentials) {
  NatsSession session({{}, 1000, 8}, "secret");
  EXPECT_TRUE(session.ConnectInfo(4222).starts_with("INFO "));
  EXPECT_EQ(session.Next(kConnect.substr(0, 13)).consumed, 0);
  EXPECT_EQ(session.Next(kConnect).consumed, kConnect.size());
  EXPECT_EQ(session.Next("PING\r\n").output, "PONG\r\n");

  NatsSession invalid({{}, 1000, 8}, "secret");
  auto rejection = invalid.Next("CONNECT {\"user\":\"stream\",\"pass\":\"wrong\"}\r\n");
  EXPECT_TRUE(rejection.close_after_output);
  EXPECT_EQ(rejection.output, "-ERR 'Authorization Violation'\r\n");
}

TEST(NatsSessionTest, FragmentedHeaderPublishKeepsBinaryBodyAndStableId) {
  NatsSession session({{}, 1000, 8}, "secret");
  session.Next(kConnect);
  session.Next("SUB _INBOX.test.* 1\r\n");
  const string headers = "NATS/1.0\r\nNats-Msg-Id: retry-id\r\n\r\n";
  const string body("\x00\xff\r\n", 4);
  const string frame = "HPUB work.tasks _INBOX.test.one " + to_string(headers.size()) + " " +
                       to_string(headers.size() + body.size()) + "\r\n" + headers + body + "\r\n";
  EXPECT_EQ(session.Next(string_view(frame).substr(0, frame.size() - 1)).consumed, 0);
  auto full = session.Next(frame + "PING\r\n");
  ASSERT_TRUE(full.work);
  EXPECT_EQ(full.consumed, frame.size());
  EXPECT_EQ(full.work->request.op, Op::kEnqueue);
  EXPECT_EQ(full.work->request.messages, vector<string>{body});
  auto duplicate = session.Next(frame);
  ASSERT_TRUE(duplicate.work);
  EXPECT_EQ(duplicate.work->request.request_id, full.work->request.request_id);
}

TEST(NatsSessionTest, PartitionMappingUsesNatsWildcardPositionsAndFullSubject) {
  for (auto [args, expected] :
       {pair{"97,1", "0"}, {"97,1,2", "41"}, {"97,2,1", "58"}, {"97", "21"}}) {
    auto mapping = SubjectMapping::Parse(
        absl::StrCat("work.*.*=bucket.{{partition(", args, ")}}.{{wildcard(2)}}"));
    ASSERT_TRUE(mapping.ok()) << mapping.status();
    auto result = mapping->Transform("work.order-42.paid");
    ASSERT_TRUE(result.ok() && result->has_value());
    EXPECT_EQ((*result)->bucket, expected);
    EXPECT_EQ((*result)->subject, absl::StrCat("bucket.", expected, ".paid"));
  }
  auto tail = SubjectMapping::Parse("work.*.>=bucket.{{partition(4,1)}}.>");
  ASSERT_TRUE(tail.ok());
  EXPECT_EQ((*tail->Transform("work.order-42.paid.more"))->subject, "bucket.0.paid.more");
  EXPECT_FALSE(tail->Transform("work.order-42")->has_value());
  EXPECT_FALSE(tail->Transform("work..paid")->has_value());
  for (auto invalid : {"work.*=x.{{partition(4,2)}}", "work.>=x.{{partition(4)}}",
                       "work.*=$JS.{{partition(4,1)}}", "work.*=x.{{partition(0)}}"})
    EXPECT_FALSE(SubjectMapping::Parse(invalid).ok()) << invalid;
}

TEST(NatsSessionTest, StaleAckUsesAnErrorTheGoClientRecognizes) {
  NatsSession session({{}, 1000, 8}, "secret");
  session.Next(kConnect);
  session.Next("SUB _INBOX.test.* 1\r\n");
  NatsSession::Reply response{Op::kAck, "_INBOX.test.one"};
  auto payload = StatusPayload(Code::kOk);
  Put<uint16_t>(1, &payload);
  Put<uint16_t>(static_cast<uint16_t>(Code::kStaleToken), &payload);
  auto completion = session.Complete(response, payload);
  EXPECT_EQ(completion.output,
            "HMSG _INBOX.test.one 1 30 30\r\nNATS/1.0 503 No Responders\r\n\r\n\r\n");
  EXPECT_FALSE(completion.close_after_output);
}

TEST(NatsSessionTest, FollowerAdvertisesVotersAndClosesAfterNotLeader) {
  NatsSession session({{}, 1000, 8, {"127.0.0.1:4222", "127.0.0.1:4223"}}, "secret");
  EXPECT_NE(
      session.ConnectInfo(4222).find("\"connect_urls\":[\"127.0.0.1:4222\",\"127.0.0.1:4223\"]}"),
      string::npos);
  EXPECT_EQ(NatsSession({{}, 1000, 8}, "secret").ConnectInfo(1).find("connect_urls"), string::npos);
  session.Next(kConnect);
  session.Next("SUB _INBOX.test.* 1\r\n");
  const auto not_leader = ErrorPayload(Code::kNotLeader, "not leader");
  auto publish = session.Complete({Op::kEnqueue, "_INBOX.test.one", 1}, not_leader);
  EXPECT_TRUE(publish.close_after_output);
  EXPECT_NE(publish.output.find("\"err_code\":10009"), string::npos);
  auto ack = session.Complete({Op::kAck, "_INBOX.test.two", 1}, not_leader);
  EXPECT_TRUE(ack.close_after_output);
  EXPECT_NE(ack.output.find("503 No Responders"), string::npos);
  auto pull = session.Complete({Op::kTake, {}, 1}, not_leader);
  EXPECT_TRUE(pull.close_after_output);
  EXPECT_TRUE(pull.output.empty());
}

TEST(NatsSessionTest, AckBodiesMapToSettleRequests) {
  NatsSession session({{}, 1000, 8, {}, 3}, "secret");
  session.Next(kConnect);
  const string token(32, 'a');
  auto ack = [&](string_view body) {
    const string frame = absl::StrCat("PUB $JS.ACK._.DFLY.WORK.WORKERS.1.1.1.0.0.", token,
                                      " _INBOX.x ", body.size(), "\r\n", body, "\r\n");
    return session.Next(frame);
  };
  auto nak = ack("-NAK");
  ASSERT_TRUE(nak.work);
  EXPECT_EQ(nak.work->request.op, Op::kNack);
  EXPECT_EQ(nak.work->request.nack_kind, 0);
  auto delayed = ack("-NAK {\"delay\": 1500000}");
  ASSERT_TRUE(delayed.work);
  EXPECT_EQ(delayed.work->request.nack_kind, static_cast<uint8_t>(NackKind::kDelay));
  EXPECT_EQ(delayed.work->request.delay_ms, 2);
  auto progress = ack("+WPI");
  ASSERT_TRUE(progress.work);
  EXPECT_EQ(progress.work->request.op, Op::kTouch);
  auto term = ack("+TERM");
  ASSERT_TRUE(term.work);
  EXPECT_EQ(term.work->request.nack_kind, static_cast<uint8_t>(NackKind::kTerminate));
  EXPECT_FALSE(ack("+NXT").work);
  EXPECT_FALSE(ack("-NAK {\"delay\": \"x\"}").work);
}
}  // namespace
}  // namespace dfly::stream
