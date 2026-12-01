// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

type failedMessage struct {
	position, seq uint64
	reason        byte
	attempt       uint32
	body          []byte
}

func retryArgs(attempts int, backoff string) []string {
	return []string{fmt.Sprintf("--stream_max_attempts=%d", attempts),
		"--stream_retry_backoff_ms=" + backoff, "--stream_failed_retention_ms=600000",
		"--stream_max_failed=16"}
}

func nack(t *testing.T, c *streamClient, expected uint16, tokens ...[16]byte) {
	t.Helper()
	payload := be.AppendUint16(slices.Clone(c.resource), uint16(len(tokens)))
	want := be.AppendUint16(nil, uint16(len(tokens)))
	for _, token := range tokens {
		payload = append(payload, token[:]...)
		want = be.AppendUint16(want, expected)
	}
	r, err := c.call(nackOp, payload)
	require(t, err)
	check(t, r.code == ok && bytes.Equal(r.body, want), "NACK reply = %+v, want %x", r, want)
}

func listFailed(t *testing.T, c *streamClient, from uint64, count uint16) (uint64, []failedMessage) {
	t.Helper()
	payload := be.AppendUint64(slices.Clone(c.resource), from)
	payload = be.AppendUint16(payload, count)
	payload = be.AppendUint32(payload, maxFrame-12)
	r, err := c.call(failedOp, payload)
	require(t, err)
	check(t, r.code == ok && len(r.body) >= 10, "FAILED reply = %+v", r)
	next, rows, data := be.Uint64(r.body), be.Uint16(r.body[8:]), r.body[10:]
	var result []failedMessage
	for range rows {
		check(t, len(data) >= 25, "truncated Failed entry")
		size := int(be.Uint32(data[21:]))
		check(t, len(data)-25 >= size, "truncated Failed body")
		result = append(result, failedMessage{be.Uint64(data), be.Uint64(data[8:]), data[16],
			be.Uint32(data[17:]), data[25 : 25+size]})
		data = data[25+size:]
	}
	check(t, len(data) == 0, "unexpected trailing Failed bytes")
	return next, result
}

func expectFailed(t *testing.T, c *streamClient, want []failedMessage) {
	t.Helper()
	next, got := listFailed(t, c, 0, 16)
	check(t, next == uint64(len(want))+1 && len(got) == len(want), "Failed list = %+v, next %d", got, next)
	for i := range want {
		check(t, got[i].position == want[i].position && got[i].seq == want[i].seq &&
			got[i].reason == want[i].reason && got[i].attempt == want[i].attempt &&
			bytes.Equal(got[i].body, want[i].body), "Failed[%d] = %+v, want %+v", i, got[i], want[i])
	}
}

func TestNativeNackFailedAcrossFailover(t *testing.T) {
	group := newConfiguredCluster(t, false, clusterConfig{args: retryArgs(2, "0")})
	leader := group.leader()
	c := group.streamClient(leader)
	a, b, settled := []byte("nacked"), []byte("expired"), []byte("settled")
	expectSequences(t, enqueue(t, c, ok, newID(), a, b, settled), 1, 2, 3)

	// Two NACKs reach the attempt limit. The message fails with reason 1.
	first := take(t, c, ok, 1, maxFrame-12, 0)
	expectDelivery(t, first[0], 1, 1, a)
	nack(t, c, ok, first[0].token)
	second := take(t, c, ok, 1, maxFrame-12, 0)
	expectDelivery(t, second[0], 1, 2, a)
	nack(t, c, ok, second[0].token)
	nack(t, c, staleToken, second[0].token)

	// The first settlement wins. Later NACKs and ACKs report the settled result.
	rest := take(t, c, ok, 2, maxFrame-12, 0)
	check(t, len(rest) == 2, "expected two deliveries, got %d", len(rest))
	expectDelivery(t, rest[0], 2, 1, b)
	expectDelivery(t, rest[1], 3, 1, settled)
	ack(t, c, ok, rest[1].token)
	nack(t, c, tokenAlreadySettled, rest[1].token)
	ack(t, c, ok, rest[1].token)

	// The lease outlives the leader. After it expires the new leader redelivers, and the old
	// token is stale.
	group.stop(leader, true)
	leader = group.leader()
	c = group.streamClient(leader)
	retried := take(t, c, ok, 1, maxFrame-12, 4500)
	check(t, len(retried) == 1, "expected a redelivery after failover")
	expectDelivery(t, retried[0], 2, 2, b)
	nack(t, c, staleToken, rest[0].token)
	ack(t, c, staleToken, rest[0].token)

	// The second lease expires as well, so the message fails with reason 2.
	want := []failedMessage{{1, 1, 1, 2, a}, {2, 2, 2, 2, b}}
	eventually(t, 2*lease+time.Second, "expired message moved to Failed", func() bool {
		_, got := listFailed(t, c, 0, 16)
		return len(got) == 2
	})
	expectFailed(t, c, want)
	next, page := listFailed(t, c, 0, 1)
	check(t, next == 2 && len(page) == 1 && page[0].position == 1, "first page = %+v, next %d", page, next)
	next, page = listFailed(t, c, next, 1)
	check(t, next == 3 && len(page) == 1 && page[0].position == 2, "second page = %+v, next %d", page, next)
	check(t, len(take(t, c, ok, 1, maxFrame-12, 100)) == 0, "Failed message redelivered")

	// Every replica replays the same Failed list, from the log or after a full restart.
	group.stopAll(true)
	group.startAll()
	expectFailed(t, group.streamClient(group.leader()), want)
}

func TestNATSConsumerControl(t *testing.T) {
	group := newConfiguredCluster(t, true, clusterConfig{args: retryArgs(3, "0")})
	leader := group.leader()
	nc, js := connectNATS(t, group.nodes[leader].nats)
	info, err := js.ConsumerInfo(natsStream, natsConsumer)
	require(t, err)
	check(t, info.Config.MaxDeliver == 3, "MaxDeliver = %d", info.Config.MaxDeliver)
	sub := bindNATS(t, js)
	sync := nats.AckWait(natsWait)

	first := []byte("terminated")
	_, err = js.Publish(natsSubject, first)
	require(t, err)
	msg, _ := pullOne(t, sub, 1, 1, first)
	require(t, msg.Nak(sync))
	err = (&nats.Msg{Sub: sub, Reply: msg.Reply}).Nak(sync)
	check(t, errors.Is(err, nats.ErrNoResponders), "stale Nak error = %v", err)

	// A delayed NAK holds the message back for the requested time.
	msg, _ = pullOne(t, sub, 1, 2, first)
	nakAt := time.Now()
	require(t, msg.NakWithDelay(time.Second, sync))
	messages, err := sub.Fetch(1, nats.MaxWait(300*time.Millisecond))
	check(t, errors.Is(err, nats.ErrTimeout) && len(messages) == 0,
		"delayed message returned early: %d messages, error %v", len(messages), err)
	msg, _ = pullOne(t, sub, 1, 3, first)
	check(t, time.Since(nakAt) >= 900*time.Millisecond, "redelivered %v after the delayed NAK",
		time.Since(nakAt))

	// Progress keeps a lease past its original deadline without another attempt.
	second := []byte("in progress")
	_, err = js.Publish(natsSubject, second)
	require(t, err)
	require(t, msg.Term(sync))
	progress, _ := pullOne(t, sub, 2, 1, second)
	for range 3 {
		time.Sleep(lease / 2)
		require(t, progress.InProgress(sync))
	}
	messages, err = sub.Fetch(1, nats.MaxWait(lease/2))
	check(t, errors.Is(err, nats.ErrTimeout) && len(messages) == 0,
		"leased message redelivered during progress: %d messages, error %v", len(messages), err)
	require(t, progress.AckSync())

	// +TERM failed the first message with one attempt left. It stays out of delivery.
	messages, err = sub.Fetch(1, nats.MaxWait(300*time.Millisecond))
	check(t, errors.Is(err, nats.ErrTimeout) && len(messages) == 0,
		"terminated message redelivered: %d messages, error %v", len(messages), err)
	nc.Close()
	expectFailed(t, group.streamClient(leader), []failedMessage{{1, 1, 3, 3, first}})
}
