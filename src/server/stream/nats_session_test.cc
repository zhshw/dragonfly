// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream/nats_session.h"

#include <gtest/gtest.h>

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

TEST(NatsSessionTest, StaleAckUsesAnErrorTheGoClientRecognizes) {
  NatsSession session({{}, 1000, 8}, "secret");
  session.Next(kConnect);
  session.Next("SUB _INBOX.test.* 1\r\n");
  NatsSession::Reply response{Op::kAck, "_INBOX.test.one"};
  auto payload = StatusPayload(Code::kOk);
  Put<uint16_t>(1, &payload);
  Put<uint16_t>(static_cast<uint16_t>(Code::kStaleToken), &payload);
  EXPECT_EQ(session.Complete(response, payload),
            "HMSG _INBOX.test.one 1 30 30\r\nNATS/1.0 503 No Responders\r\n\r\n\r\n");
}
}  // namespace
}  // namespace dfly::stream
