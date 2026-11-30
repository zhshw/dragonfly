// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"bytes"
	"errors"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	natsStream   = "WORK"
	natsConsumer = "WORKERS"
	natsSubject  = "work.tasks"
	natsWait     = 5 * time.Second
)

func dialNATS(address, credential string) (*nats.Conn, error) {
	return nats.Connect("nats://"+address, nats.UserInfo("stream", credential),
		nats.Timeout(time.Second), nats.NoReconnect())
}

func connectNATS(t *testing.T, address string) (*nats.Conn, nats.JetStreamContext) {
	t.Helper()
	nc, err := dialNATS(address, password)
	require(t, err)
	t.Cleanup(nc.Close)
	require(t, nc.FlushTimeout(time.Second))
	js, err := nc.JetStream(nats.MaxWait(natsWait))
	require(t, err)
	return nc, js
}

func bindNATS(t *testing.T, js nats.JetStreamContext) *nats.Subscription {
	t.Helper()
	sub, err := js.PullSubscribe(natsSubject, natsConsumer, nats.Bind(natsStream, natsConsumer))
	require(t, err)
	return sub
}

func pullOne(t *testing.T, sub *nats.Subscription, sequence, attempt uint64, body []byte) (*nats.Msg, *nats.MsgMetadata) {
	t.Helper()
	messages, err := sub.Fetch(1)
	require(t, err)
	check(t, len(messages) == 1, "expected one delivery, got %d", len(messages))
	msg := messages[0]
	meta, err := msg.Metadata()
	require(t, err)
	check(t, meta.Stream == natsStream && meta.Consumer == natsConsumer &&
		meta.Sequence.Stream == sequence && meta.NumDelivered == attempt && bytes.Equal(msg.Data, body),
		"unexpected delivery metadata %+v or body %x", meta, msg.Data)
	return msg, meta
}

func expectPubAck(t *testing.T, ack *nats.PubAck, sequence uint64, duplicate bool) {
	t.Helper()
	check(t, ack != nil && ack.Stream == natsStream && ack.Sequence == sequence && ack.Duplicate == duplicate,
		"publish ACK = %+v, want sequence %d duplicate %t", ack, sequence, duplicate)
}

func publishWithPausedFollowers(t *testing.T, group *cluster, leader int, nc *nats.Conn,
	js nats.JetStreamContext, msg *nats.Msg) {
	t.Helper()
	future := func() nats.PubAckFuture {
		for i := range group.nodes {
			if i == leader {
				continue
			}
			follower := group.nodes[i].process
			require(t, follower.Signal(syscall.SIGSTOP))
			defer func() { require(t, follower.Signal(syscall.SIGCONT)) }()
		}
		future, err := js.PublishMsgAsync(msg)
		require(t, err)
		// PONG proves the listener parsed the publish. Both followers remain paused.
		require(t, nc.FlushTimeout(time.Second))
		select {
		case ack := <-future.Ok():
			t.Fatalf("publish acknowledged with both followers paused: %+v", ack)
		case err := <-future.Err():
			t.Fatalf("publish failed with both followers paused: %v", err)
		case <-time.After(250 * time.Millisecond):
		}
		return future
	}()
	select {
	case ack := <-future.Ok():
		expectPubAck(t, ack, 1, false)
	case err := <-future.Err():
		t.Fatalf("publish after follower resume: %v", err)
	case <-time.After(natsWait):
		t.Fatal("publish did not complete after followers resumed")
	}
}

func TestNATSThreeReplicas(t *testing.T) {
	group := newCluster(t, true)
	leader := group.leader()
	nc, err := dialNATS(group.nodes[leader].nats, password+"-wrong")
	if nc != nil {
		nc.Close()
	}
	check(t, errors.Is(err, nats.ErrAuthorization), "bad password error = %v", err)

	nc, js := connectNATS(t, group.nodes[leader].nats)
	info, err := js.StreamInfo(natsStream)
	require(t, err)
	check(t, info.Config.Name == natsStream && info.Config.Retention == nats.WorkQueuePolicy &&
		info.Config.Storage == nats.FileStorage && info.Config.Replicas == 3, "stream config = %+v", info.Config)
	_, err = js.StreamInfo("MISSING")
	check(t, errors.Is(err, nats.ErrStreamNotFound), "missing stream error = %v", err)
	sub := bindNATS(t, js)
	_, err = js.PullSubscribe(natsSubject, "MISSING", nats.Bind(natsStream, "MISSING"))
	check(t, errors.Is(err, nats.ErrConsumerNotFound), "missing consumer error = %v", err)

	msg := nats.NewMsg(natsSubject)
	msg.Data = []byte("\x00\xff\r\nstream")
	msg.Header.Set(nats.MsgIdHdr, "nats-fixture-request")
	publishedAt := time.Now().Truncate(time.Millisecond)
	publishWithPausedFollowers(t, group, leader, nc, js, msg)
	first, firstMeta := pullOne(t, sub, 1, 1, msg.Data)
	check(t, !firstMeta.Timestamp.Before(publishedAt) && !firstMeta.Timestamp.After(time.Now()),
		"unexpected publish timestamp %v", firstMeta.Timestamp)
	group.stop(leader, true)
	nc.Close()

	newLeader := group.leader()
	check(t, newLeader != leader, "leader did not change")
	_, js = connectNATS(t, group.nodes[newLeader].nats)
	ack, err := js.PublishMsg(msg)
	require(t, err)
	expectPubAck(t, ack, 1, true)
	sub = bindNATS(t, js)
	redelivery, redeliveredMeta := pullOne(t, sub, 1, 2, msg.Data)
	check(t, redeliveredMeta.Sequence.Consumer == firstMeta.Sequence.Consumer+1 &&
		redeliveredMeta.Timestamp.Equal(firstMeta.Timestamp) && redelivery.Reply != first.Reply,
		"redelivery metadata = %+v, first = %+v", redeliveredMeta, firstMeta)

	// Use the old ACK subject over the new leader's connection.
	stale := nats.Msg{Sub: sub, Reply: first.Reply}
	err = stale.AckSync()
	check(t, errors.Is(err, nats.ErrNoResponders), "stale AckSync error = %v", err)
	require(t, redelivery.AckSync())

	group.stopAll(true)
	group.startAll()
	leader = group.leader()
	_, js = connectNATS(t, group.nodes[leader].nats)
	sub = bindNATS(t, js)
	receipt := nats.Msg{Sub: sub, Reply: redelivery.Reply}
	require(t, receipt.AckSync())
	ack, err = js.PublishMsg(msg)
	require(t, err)
	expectPubAck(t, ack, 1, true)
	messages, err := sub.Fetch(1, nats.MaxWait(300*time.Millisecond))
	check(t, errors.Is(err, nats.ErrTimeout) && len(messages) == 0,
		"ACKed message redelivered after restart: %d messages, error %v", len(messages), err)

	ack, err = js.Publish(natsSubject, []byte("partial batch"))
	require(t, err)
	expectPubAck(t, ack, 2, false)
	messages, err = sub.Fetch(2, nats.MaxWait(time.Second))
	require(t, err)
	check(t, len(messages) == 1 && string(messages[0].Data) == "partial batch",
		"partial batch result = %v", messages)
	require(t, messages[0].AckSync())
	check(t, strings.Contains(group.logs(), "Stream NATS I/O: Folly AsyncIoUringSocket"),
		"Folly NATS listener was not logged")
}
