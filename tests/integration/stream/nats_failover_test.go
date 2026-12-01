// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// A nats.go client with default reconnects, seeded only with a follower, discovers the voters
// from INFO and keeps publishing and acknowledging across a leader failure.
func TestNATSClientFollowsLeader(t *testing.T) {
	group := newCluster(t, true)
	leader := group.leader()
	follower := (leader + 1) % replicas
	nc, err := nats.Connect("nats://"+group.nodes[follower].nats, nats.UserInfo("stream", password),
		nats.Timeout(time.Second), nats.ReconnectWait(50*time.Millisecond), nats.MaxReconnects(-1),
		nats.ReconnectJitter(0, 0))
	require(t, err)
	defer nc.Close()
	require(t, nc.FlushTimeout(time.Second))
	check(t, len(nc.DiscoveredServers()) == replicas-1, "discovered servers = %v", nc.DiscoveredServers())
	js, err := nc.JetStream(nats.MaxWait(time.Second))
	require(t, err)

	// Retries with the original message ID on the client's reconnected connection.
	publish := func(id string) *nats.PubAck {
		t.Helper()
		var ack *nats.PubAck
		eventually(t, 15*time.Second, "publish "+id, func() bool {
			msg := nats.NewMsg(natsSubject)
			msg.Header.Set(nats.MsgIdHdr, id)
			msg.Data = []byte(id)
			ack, err = js.PublishMsg(msg)
			return err == nil
		})
		return ack
	}
	fetch := func() *nats.Msg {
		t.Helper()
		var msg *nats.Msg
		eventually(t, 15*time.Second, "fetch", func() bool {
			sub, err := js.PullSubscribe(natsSubject, natsConsumer, nats.Bind(natsStream, natsConsumer))
			if err != nil {
				return false
			}
			defer sub.Unsubscribe()
			messages, err := sub.Fetch(1, nats.MaxWait(500*time.Millisecond))
			if err != nil || len(messages) != 1 {
				return false
			}
			msg = messages[0]
			return true
		})
		return msg
	}
	ackSync := func(msg *nats.Msg) {
		t.Helper()
		eventually(t, 15*time.Second, "AckSync", func() bool { return msg.AckSync() == nil })
	}

	expectPubAck(t, publish("first"), 1, false)
	check(t, nc.ConnectedAddr() == group.nodes[leader].nats,
		"client stayed on %s, leader is %s", nc.ConnectedAddr(), group.nodes[leader].nats)
	first := fetch()
	check(t, string(first.Data) == "first", "first body = %q", first.Data)
	ackSync(first)

	group.stop(leader, true)
	newLeader := group.leader()
	expectPubAck(t, publish("first"), 1, true)
	expectPubAck(t, publish("second"), 2, false)
	check(t, nc.ConnectedAddr() == group.nodes[newLeader].nats,
		"client on %s, new leader is %s", nc.ConnectedAddr(), group.nodes[newLeader].nats)
	second := fetch()
	meta, err := second.Metadata()
	require(t, err)
	check(t, meta.Sequence.Stream == 2 && string(second.Data) == "second",
		"after failover got sequence %d body %q", meta.Sequence.Stream, second.Data)
	ackSync(second)

	sub, err := js.PullSubscribe(natsSubject, natsConsumer, nats.Bind(natsStream, natsConsumer))
	require(t, err)
	messages, err := sub.Fetch(1, nats.MaxWait(300*time.Millisecond))
	check(t, errors.Is(err, nats.ErrTimeout) && len(messages) == 0,
		"acknowledged messages delivered again: %v, %v", len(messages), err)
	t.Log(fmt.Sprintf("reconnects: %d", nc.Stats().Reconnects))
}
