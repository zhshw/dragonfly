// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"time"
)

type delivery struct {
	seq     uint64
	token   [16]byte
	attempt uint32
	body    []byte
}

func enqueue(t *testing.T, c *streamClient, expected uint16, id [16]byte, messages ...[]byte) []byte {
	t.Helper()
	r, err := c.call(enqueueOp, c.enqueuePayload(id, messages...))
	require(t, err)
	check(t, r.code == expected, "enqueue status = %d, want %d (body %x)", r.code, expected, r.body)
	return r.body
}

func expectSequences(t *testing.T, data []byte, sequences ...uint64) {
	t.Helper()
	want := be.AppendUint16(nil, uint16(len(sequences)))
	for _, sequence := range sequences {
		want = be.AppendUint64(want, sequence)
	}
	check(t, bytes.Equal(data, want), "sequence reply = %x, want %x", data, want)
}

func take(t *testing.T, c *streamClient, expected uint16, count uint16, limit, wait uint32) []delivery {
	t.Helper()
	payload := be.AppendUint16(slices.Clone(c.resource), count)
	payload = be.AppendUint32(payload, limit)
	payload = be.AppendUint32(payload, wait)
	r, err := c.call(takeOp, payload)
	require(t, err)
	check(t, r.code == expected, "take status = %d, want %d (body %x)", r.code, expected, r.body)
	if r.code != ok {
		return nil
	}
	check(t, len(r.body) >= 2, "truncated TAKE response")
	rows, data := be.Uint16(r.body), r.body[2:]
	var deliveries []delivery
	for range rows {
		check(t, len(data) >= 40, "truncated delivery header")
		size := int(be.Uint32(data[36:]))
		check(t, len(data)-40 >= size, "truncated delivery body")
		d := delivery{seq: be.Uint64(data), attempt: be.Uint32(data[24:]), body: data[40 : 40+size]}
		copy(d.token[:], data[8:24])
		deliveries = append(deliveries, d)
		data = data[40+size:]
	}
	check(t, len(data) == 0, "unexpected trailing delivery bytes")
	return deliveries
}

func ack(t *testing.T, c *streamClient, expected uint16, tokens ...[16]byte) {
	t.Helper()
	payload := be.AppendUint16(slices.Clone(c.resource), uint16(len(tokens)))
	want := be.AppendUint16(nil, uint16(len(tokens)))
	for _, token := range tokens {
		payload = append(payload, token[:]...)
		want = be.AppendUint16(want, expected)
	}
	r, err := c.call(ackOp, payload)
	require(t, err)
	check(t, r.code == ok && bytes.Equal(r.body, want), "ACK reply = %+v, want %x", r, want)
}

func expectDelivery(t *testing.T, d delivery, sequence uint64, attempt uint32, body []byte) {
	t.Helper()
	check(t, d.seq == sequence && d.attempt == attempt && bytes.Equal(d.body, body),
		"delivery sequence %d attempt %d (%d bytes), want sequence %d attempt %d (%d bytes)",
		d.seq, d.attempt, len(d.body), sequence, attempt, len(body))
}

func TestNativeThreeReplicas(t *testing.T) {
	group := newCluster(t, false)
	leader := group.leader()
	c := group.streamClient(leader)
	first, second := c.next, c.next+1
	c.next += 2
	require(t, c.write(append(frame(infoOp, first, c.resource), frame(infoOp, second, c.resource)...)))
	for range 2 {
		r, err := c.receive()
		require(t, err)
		check(t, r.op == infoOp && r.code == ok && (r.correlation == first || r.correlation == second),
			"unexpected pipelined reply: %+v", r)
		if r.correlation == first {
			first = 0
		} else {
			second = 0
		}
	}

	follower := group.streamClient((leader + 1) % replicas)
	eventually(t, 5*time.Second, "follower leader hint", func() bool {
		info, err := follower.info()
		require(t, err)
		return info.leader == group.nodes[leader].stream
	})
	hint := enqueue(t, follower, notLeader, newID(), []byte("redirect"))
	check(t, len(hint) >= 10, "truncated NOT_LEADER reply")
	hostStart := int(be.Uint16(hint)) + 8
	check(t, len(hint) >= hostStart+2, "truncated leader endpoint")
	hostEnd := hostStart + int(be.Uint16(hint[hostStart-2:]))
	check(t, len(hint) == hostEnd+2, "invalid leader endpoint")
	redirect := fmt.Sprintf("%s:%d", hint[hostStart:hostEnd], be.Uint16(hint[hostEnd:]))
	check(t, redirect == group.nodes[leader].stream, "redirect = %q", redirect)

	id := newID()
	binaryBody, secondBody := []byte("\x00\xff\r\n"), []byte("second")
	disconnected := group.streamClient(leader)
	_, err := disconnected.send(enqueueOp, disconnected.enqueuePayload(id, binaryBody, secondBody))
	require(t, err)
	eventually(t, 5*time.Second, "two committed messages", func() bool {
		info, err := c.info()
		require(t, err)
		return info.readyCount == 2
	})
	disconnected.Close()
	group.stop(leader, true)

	newLeader := group.leader()
	check(t, newLeader != leader, "leader did not change")
	c = group.streamClient(newLeader)
	expectSequences(t, enqueue(t, c, ok, id, binaryBody, secondBody), 1, 2)
	enqueue(t, c, idempotencyConflict, id, []byte("different"))
	take(t, c, responseTooSmall, 1, 4, 0)
	firstBatch := take(t, c, ok, 2, maxFrame-12, 0)
	check(t, len(firstBatch) == 2, "expected two deliveries, got %d", len(firstBatch))
	expectDelivery(t, firstBatch[0], 1, 1, binaryBody)
	expectDelivery(t, firstBatch[1], 2, 1, secondBody)
	ack(t, c, ok, firstBatch[1].token, firstBatch[1].token)
	ack(t, c, ok, firstBatch[1].token)

	retried := take(t, c, ok, 1, maxFrame-12, 4500)
	check(t, len(retried) == 1, "expected one redelivery, got %d", len(retried))
	expectDelivery(t, retried[0], 1, 2, binaryBody)
	ack(t, c, staleToken, firstBatch[0].token)
	ack(t, c, ok, retried[0].token)
	restartBody := []byte("after restart")
	expectSequences(t, enqueue(t, c, ok, newID(), restartBody), 3)

	group.stopAll(true)
	group.startAll()
	leader = group.leader()
	c = group.streamClient(leader)
	expectSequences(t, enqueue(t, c, ok, id, binaryBody, secondBody), 1, 2)
	ack(t, c, ok, firstBatch[1].token)
	remaining := take(t, c, ok, 4, maxFrame-12, 0)
	check(t, len(remaining) == 1, "expected one recovered message, got %d", len(remaining))
	expectDelivery(t, remaining[0], 3, 1, restartBody)
	ack(t, c, ok, remaining[0].token)
	check(t, len(take(t, c, ok, 1, maxFrame-12, 100)) == 0, "ACKed message redelivered")

	big := bytes.Repeat([]byte{0xa5}, 1<<20)
	expectSequences(t, enqueue(t, c, ok, newID(), big), 4)
	enqueue(t, c, queueFull, newID(), big)
	remaining = take(t, c, ok, 1, maxFrame-12, 0)
	check(t, len(remaining) == 1, "expected one large delivery, got %d", len(remaining))
	expectDelivery(t, remaining[0], 4, 1, big)
	ack(t, c, ok, remaining[0].token)

	for i := range group.nodes {
		if i != leader {
			group.stop(i, true)
		}
	}
	reply, err := c.call(enqueueOp, c.enqueuePayload(newID(), []byte("minority")))
	require(t, err)
	check(t, reply.code == notLeader || reply.code == unavailable || reply.code == outcomeUnknown,
		"minority enqueue returned code %d", reply.code)
	check(t, bytes.Contains([]byte(group.logs()), []byte("Stream client I/O: Folly AsyncIoUringSocket")),
		"Folly Stream listener was not logged")
}
