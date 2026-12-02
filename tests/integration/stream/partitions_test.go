// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	partitionCount   = 4
	unknownPartition = 5
)

// Returns a client of node i addressing the given partition.
func (c *cluster) partitionClient(i int, partition uint32) *streamClient {
	c.t.Helper()
	client := c.streamClient(i)
	client.resource = be.AppendUint32(append([]byte(nil), c.queue[:]...), partition)
	return client
}

// Waits until some running node leads the partition and returns it.
func (c *cluster) partitionLeader(partition uint32) int {
	c.t.Helper()
	leader := -1
	eventually(c.t, 12*time.Second, fmt.Sprintf("a ready leader of partition %d", partition), func() bool {
		for i := range c.nodes {
			if c.nodes[i].process == nil {
				continue
			}
			client, err := dialStream(c.nodes[i].stream, c.queue, time.Second)
			if err != nil {
				continue
			}
			client.resource = be.AppendUint32(append([]byte(nil), c.queue[:]...), partition)
			info, err := client.info()
			client.Close()
			if err == nil && info.role == 2 && info.ready {
				leader = i
				return true
			}
		}
		return false
	})
	return leader
}

func TestStaticPartitionsAreIndependentGroups(t *testing.T) {
	group := newConfiguredCluster(t, false, clusterConfig{
		args: []string{fmt.Sprintf("--stream_partitions=%d", partitionCount)}})
	leaders := make([]int, partitionCount)
	for p := range uint32(partitionCount) {
		leaders[p] = group.partitionLeader(p)
		c := group.partitionClient(leaders[p], p)
		body := []byte(fmt.Sprintf("partition %d", p))
		expectSequences(t, enqueue(t, c, ok, newID(), body, body), 1, 2)
		got := take(t, c, ok, 1, maxFrame-12, 0)
		check(t, len(got) == 1, "partition %d: expected one delivery", p)
		expectDelivery(t, got[0], 1, 1, body)
		ack(t, c, ok, got[0].token)
	}

	// An unknown partition reaches no group.
	c := group.partitionClient(0, partitionCount+1)
	r, err := c.call(infoOp, c.resource)
	require(t, err)
	check(t, r.code == unknownPartition, "unknown partition INFO code = %d", r.code)

	// Stopping one node elects new leaders only for the partitions it led. The others keep
	// serving from the same leader.
	stopped := leaders[0]
	group.stop(stopped, true)
	for p := range uint32(partitionCount) {
		leader := group.partitionLeader(p)
		check(t, leaders[p] == stopped || leader == leaders[p],
			"partition %d moved from node %d to %d without losing its leader", p, leaders[p], leader)
		c := group.partitionClient(leader, p)
		expectSequences(t, enqueue(t, c, ok, newID(), []byte("after failover")), 3)
	}

	// Each partition recovers its own log after a full restart.
	group.stopAll(true)
	group.startAll()
	for p := range uint32(partitionCount) {
		c := group.partitionClient(group.partitionLeader(p), p)
		got := take(t, c, ok, 4, maxFrame-12, 0)
		check(t, len(got) == 2 && got[0].seq == 2 && got[1].seq == 3,
			"partition %d recovered %d deliveries", p, len(got))
		ack(t, c, ok, got[0].token, got[1].token)
	}
	check(t, len(take(t, group.partitionClient(group.partitionLeader(0), 0), ok, 1,
		maxFrame-12, 100)) == 0, "ACKed message redelivered")
}

func TestNATSPartitionRouting(t *testing.T) {
	group := newConfiguredCluster(t, true, clusterConfig{args: []string{"--stream_partitions=4"}})
	tags := []string{"alpha", "bar", "order-42", "beta"}
	leaders := make([]int, len(tags))
	for p := range tags {
		leaders[p] = group.partitionLeader(uint32(p))
	}

	// Publish through a follower of the order-42 partition so this exercises forwarding.
	entry := (leaders[2] + 1) % replicas
	nc, js := connectNATS(t, group.nodes[entry].nats)
	want := make(map[uint64]string)
	for p, tag := range tags {
		subject := fmt.Sprintf("work.tasks.{%s}.created", tag)
		ack, err := js.Publish(subject, []byte(tag), nats.MsgId("id-"+tag))
		require(t, err)
		seq := uint64(p)<<48 | 1
		expectPubAck(t, ack, seq, false)
		want[seq] = subject
	}
	subject := "work.tasks.{order-42}.paid"
	ack, err := js.Publish(subject, []byte("paid"), nats.MsgId("id-paid"))
	require(t, err)
	const paid = uint64(2)<<48 | 2
	expectPubAck(t, ack, paid, false)
	want[paid] = subject
	info, err := js.StreamInfo(natsStream)
	require(t, err)
	check(t, info.State.Msgs == 5 && info.State.Bytes == uint64(len("alphabarorder-42betapaid")), "aggregate state %+v", info.State)
	for seq, subject := range want {
		msg, err := js.GetMsg(natsStream, seq)
		require(t, err)
		check(t, msg.Sequence == seq && msg.Subject == subject && !msg.Time.IsZero(), "sequence lookup %+v", msg)
	}
	_, err = js.GetLastMsg(natsStream, subject)
	var apiErr *nats.APIError
	check(t, errors.As(err, &apiErr) && apiErr.Code == 400, "subject lookup error %v", err)
	_, err = js.Publish(subject, []byte("unexpected"), nats.ExpectLastSequencePerSubject(paid))
	check(t, errors.As(err, &apiErr) && apiErr.Code == 400, "conditional publish error %v", err)
	nc.Close()
	group.stopAll(true)

	// Old ACK addresses and message sequences can still refer to any existing group.
	group.config.args = []string{"--stream_partitions=2"}
	group.start(0)
	select {
	case <-group.nodes[0].done:
		check(t, group.nodes[0].err != nil && strings.Contains(group.logs(), "omits existing queue partition"),
			"shrinking the group range did not report the excluded partition")
	case <-time.After(5 * time.Second):
		t.Fatal("queue node accepted a range that omits existing groups")
	}
	group.stop(0, true)

	// Opening two additional Raft groups cannot redistribute the persisted four-way layout.
	group.config.args = []string{"--stream_partitions=6"}
	group.startAll()
	for p := range uint32(6) {
		group.partitionLeader(uint32(p))
	}
	_, js = connectNATS(t, group.nodes[entry].nats)
	ack, err = js.Publish(subject, []byte("paid"), nats.MsgId("id-paid"))
	require(t, err)
	expectPubAck(t, ack, paid, true)
	sub := bindNATS(t, js)
	msgs, err := sub.Fetch(len(want), nats.MaxWait(natsWait))
	require(t, err)
	check(t, len(msgs) == len(want), "got %d of %d messages", len(msgs), len(want))
	for _, msg := range msgs {
		meta, err := msg.Metadata()
		require(t, err)
		expected, ok := want[meta.Sequence.Stream]
		check(t, ok && msg.Subject == expected, "sequence %d subject %q, want %q", meta.Sequence.Stream, msg.Subject, expected)
		delete(want, meta.Sequence.Stream)
		require(t, msg.AckSync())
	}
	_, err = js.GetMsg(natsStream, paid)
	check(t, errors.Is(err, nats.ErrMsgNotFound), "read settled message: %v", err)
	for p := range tags {
		client := group.partitionClient(group.partitionLeader(uint32(p)), uint32(p))
		info, err := client.info()
		require(t, err)
		check(t, info.readyCount == 0 && info.inflight == 0, "partition %d still has deliveries: %+v", p, info)
	}
}

// Multiple requests share the link from one ingress to the remote partition leader.
// Match each PubAck to its own body, including requests retried after losing that link.
func TestNATSForwardedReplies(t *testing.T) {
	group := newConfiguredCluster(t, true, clusterConfig{args: []string{"--stream_partitions=4"}})
	const partition = 2
	const subject = "work.tasks.{order-42}.forward"
	leader := group.partitionLeader(partition)
	entry := (leader + 1) % replicas
	const clients = 16
	var conns [clients]*nats.Conn
	var streams [clients]nats.JetStreamContext
	for i := range clients {
		conns[i], streams[i] = connectNATS(t, group.nodes[entry].nats)
	}
	publish := func(prefix string) {
		t.Helper()
		start := make(chan struct{})
		results := make(chan error, clients)
		for i, js := range streams {
			go func() {
				<-start
				for j := range 4 {
					id := fmt.Sprintf("%s-%d-%d", prefix, i, j)
					ack, err := js.Publish(subject, []byte(id), nats.MsgId(id))
					if err != nil {
						results <- err
						return
					}
					if ack.Sequence>>48 != partition {
						results <- fmt.Errorf("%s routed to sequence %d", id, ack.Sequence)
						return
					}
					msg, err := js.GetMsg(natsStream, ack.Sequence)
					if err != nil {
						results <- err
						return
					}
					if msg.Sequence != ack.Sequence || string(msg.Data) != id {
						results <- fmt.Errorf("PubAck for %s points to %q at %d", id, msg.Data, msg.Sequence)
						return
					}
				}
				results <- nil
			}()
		}
		close(start)
		for range clients {
			require(t, <-results)
		}
	}
	publish("healthy")

	// PONG on each ingress connection shows that it parsed the publish before the peer exits.
	victim := group.nodes[leader].process
	require(t, victim.Signal(syscall.SIGSTOP))
	defer victim.Signal(syscall.SIGCONT)
	for i, js := range streams {
		id := fmt.Sprintf("retry-%d-0", i)
		_, err := js.PublishAsync(subject, []byte(id), nats.MsgId(id))
		require(t, err)
	}
	for _, nc := range conns {
		require(t, nc.FlushTimeout(natsWait))
	}
	group.stop(leader, true)
	for p := range uint32(partitionCount) {
		group.partitionLeader(p)
	}
	publish("retry")
	info, err := streams[0].StreamInfo(natsStream)
	require(t, err)
	check(t, info.State.Msgs == 2*clients*4, "recovered %d messages, want %d", info.State.Msgs, 2*clients*4)
}

func TestNATSLogicalBucketAndNativeTag(t *testing.T) {
	group := newConfiguredCluster(t, true, clusterConfig{args: []string{
		"--stream_partitions=4", "--stream_nats_mapping=events.*.*=work.{{partition(4,1)}}.{{wildcard(1)}}.{{wildcard(2)}}",
	}})
	for p := range uint32(partitionCount) {
		group.partitionLeader(p)
	}
	_, js := connectNATS(t, group.nodes[0].nats)
	pub, err := js.Publish("events.order-42.paid", []byte("paid"), nats.MsgId("payment"))
	require(t, err)

	// The NATS logical bucket is 0. Redis hashes its decimal text to slot 13907.
	const p = uint32(3)
	expectPubAck(t, pub, uint64(p)<<48|1, false)
	client := group.partitionClient(group.partitionLeader(p), p)
	id := newID()
	send := func(c *streamClient, generation uint64) response {
		t.Helper()
		body := be.AppendUint64(append([]byte(nil), c.resource...), generation)
		key := "billing:{0}:receipt"
		body = append(be.AppendUint16(body, uint16(len(key))), key...)
		body = append(body, c.enqueuePayload(id, []byte("native"))[len(c.resource):]...)
		r, err := c.call(enqueueKeyOp, body)
		require(t, err)
		return r
	}
	for _, r := range []response{
		send(group.partitionClient(group.partitionLeader(0), 0), 1), send(client, 2),
	} {
		check(t, r.code == 16 && len(r.body) >= 14, "expected MOVED, got %+v", r)
		hint := r.body[2+int(be.Uint16(r.body)):]
		check(t, len(hint) == 12 && be.Uint32(hint) == p && be.Uint64(hint[4:]) == 1, "invalid owner hint %x", hint)
	}
	r := send(client, 1)
	check(t, r.code == ok, "keyed enqueue: %+v", r)
	expectSequences(t, r.body, 2)
	msgs, err := bindNATS(t, js).Fetch(2)
	require(t, err)
	check(t, len(msgs) == 2 && msgs[0].Subject == "work.0.order-42.paid" && string(msgs[1].Data) == "native", "unexpected deliveries %v", msgs)
	for _, msg := range msgs {
		require(t, msg.AckSync())
	}
}

// A single logical permit can visit a group that started with zero permits. Keeping a lease
// open over cluster recovery must not allow another ingress to issue a second one.
func TestNATSSharedAckLimit(t *testing.T) {
	group := newConfiguredCluster(t, true, clusterConfig{args: []string{
		"--stream_partitions=4", "--stream_max_inflight=1", "--stream_lease_ms=30000",
	}})
	for p := range uint32(partitionCount) {
		group.partitionLeader(p)
	}
	nc, js := connectNATS(t, group.nodes[0].nats)
	_, err := js.Publish("work.tasks.{beta}.a", []byte("group three"))
	require(t, err)
	sub := bindNATS(t, js)
	msgs, err := sub.Fetch(1, nats.MaxWait(natsWait))
	require(t, err)
	check(t, len(msgs) == 1, "first delivery count = %d", len(msgs))
	ackSubject := msgs[0].Reply
	_, err = js.Publish("work.tasks.{bar}.b", []byte("group one"))
	require(t, err)
	nc.Close()
	group.stopAll(true)
	group.startAll()
	for p := range uint32(partitionCount) {
		group.partitionLeader(p)
	}
	_, other := connectNATS(t, group.nodes[1].nats)
	sub = bindNATS(t, other)
	msgs, err = sub.Fetch(1, nats.MaxWait(350*time.Millisecond))
	check(t, len(msgs) == 0 && err != nil, "exceeded MaxAckPending after restart: %d, %v", len(msgs), err)
	nc, _ = connectNATS(t, group.nodes[2].nats)
	_, err = nc.Request(ackSubject, []byte("+ACK"), time.Second)
	require(t, err)
	msgs, err = sub.Fetch(1, nats.MaxWait(natsWait))
	require(t, err)
	check(t, len(msgs) == 1 && string(msgs[0].Data) == "group one", "released permit did not reach partition one")
	require(t, msgs[0].AckSync())

	// Competing pulls on the same partition share its last credit until ACK commits.
	for _, body := range []string{"first", "second"} {
		_, err := other.Publish("work.tasks.{bar}.same", []byte(body))
		require(t, err)
	}
	_, js0 := connectNATS(t, group.nodes[0].nats)
	subs := []*nats.Subscription{sub, bindNATS(t, js0)}
	type pullResult struct {
		messages []*nats.Msg
		err      error
	}
	results := make(chan pullResult, len(subs))
	start := make(chan struct{})
	for _, consumer := range subs {
		go func() {
			<-start
			got, err := consumer.Fetch(1, nats.MaxWait(time.Second))
			results <- pullResult{got, err}
		}()
	}
	close(start)
	var claimed []*nats.Msg
	for range subs {
		r := <-results
		if r.err != nil && !errors.Is(r.err, nats.ErrTimeout) {
			require(t, r.err)
		}
		claimed = append(claimed, r.messages...)
	}
	check(t, len(claimed) == 1 && string(claimed[0].Data) == "first", "concurrent pulls returned %v", claimed)
	require(t, claimed[0].AckSync())
	msgs, err = sub.Fetch(1, nats.MaxWait(natsWait))
	require(t, err)
	check(t, len(msgs) == 1 && string(msgs[0].Data) == "second", "after ACK got %v", msgs)
	require(t, msgs[0].AckSync())
}

const moveCredential = "slot-move-fixture"

type slotMove struct {
	id             [16]byte
	slot           uint16
	source, target uint32
	generation     uint64
}

func (m slotMove) payload(c *streamClient) []byte {
	b := append(append([]byte(nil), c.resource...), m.id[:]...)
	b = be.AppendUint16(b, m.slot)
	b = be.AppendUint32(b, m.source)
	b = be.AppendUint32(b, m.target)
	return be.AppendUint64(b, m.generation)
}

func (c *cluster) waitMove(directory uint32, m slotMove, phase byte) {
	c.t.Helper()
	leader := c.partitionLeader(directory)
	client, err := dialStreamAs(c.nodes[leader].stream, c.queue, time.Second, "admin", moveCredential)
	require(c.t, err)
	defer client.Close()
	client.resource = be.AppendUint32(append([]byte(nil), c.queue[:]...), directory)
	eventually(c.t, 8*time.Second, fmt.Sprintf("migration phase %d", phase), func() bool {
		r, err := client.call(moveSlotOp, m.payload(client))
		if err != nil || r.code != ok || len(r.body) != 13 || r.body[0] != phase {
			return false
		}
		owner := m.target
		if phase == 15 {
			owner = m.source
		}
		check(c.t, be.Uint32(r.body[1:]) == owner && be.Uint64(r.body[5:]) == m.generation+1, "bad cutover %x", r.body)
		return true
	})
}

func TestNATSMoveSlotWithOutstandingLease(t *testing.T) {
	group := newConfiguredCluster(t, true, clusterConfig{args: []string{
		"--stream_partitions=4", "--stream_admin_password=" + moveCredential, "--stream_lease_ms=30000",
		"--stream_nats_mapping=orders.*.*=work.{{partition(4,1)}}.{{wildcard(1)}}.{{wildcard(2)}}",
	}})
	for p := range uint32(4) {
		group.partitionLeader(p)
	}
	nc, js := connectNATS(t, group.nodes[1].nats)
	const subject = "orders.order-42.paid"
	pub, err := js.Publish(subject, []byte("before cutover"), nats.MsgId("original"))
	require(t, err)
	const oldSeq = uint64(3)<<48 | 1
	expectPubAck(t, pub, oldSeq, false)
	sub := bindNATS(t, js)
	msgs, err := sub.Fetch(1, nats.MaxWait(natsWait))
	require(t, err)
	check(t, len(msgs) == 1 && msgs[0].Subject == "work.0.order-42.paid", "wrong source delivery")
	originalAck := msgs[0].Reply
	// Redis slot of the logical bucket "0".
	move := slotMove{newID(), 13907, 3, 1, 1}
	directory := group.partitionLeader(0)
	regular := group.partitionClient(directory, 0)
	r, err := regular.call(moveSlotOp, move.payload(regular))
	require(t, err)
	check(t, r.code == 3, "ordinary client could submit a move: %+v", r)
	group.waitMove(0, move, 5) // Cutover while the source lease pins the delivery fence.
	stored, err := js.GetMsg(natsStream, oldSeq)
	require(t, err)
	check(t, string(stored.Data) == "before cutover" && stored.Subject == msgs[0].Subject, "source lookup after cutover: %+v", stored)
	ci, err := js.ConsumerInfo(natsStream, natsConsumer)
	require(t, err)
	check(t, ci.NumAckPending == 1 && ci.NumPending == 0, "lease count across move: %+v", ci)
	pub, err = js.Publish(subject, []byte("before cutover"), nats.MsgId("original"))
	require(t, err)
	expectPubAck(t, pub, oldSeq, true)
	pub, err = js.Publish(subject, []byte("after cutover"), nats.MsgId("new"))
	require(t, err)
	expectPubAck(t, pub, uint64(1)<<48|1, false)
	// Complete an unrelated slot while the incoming slot is still fenced.
	pub, err = js.Publish("work.tasks.{bar}.other", []byte("unrelated"))
	require(t, err)
	msgs, err = sub.Fetch(1, nats.MaxWait(natsWait))
	require(t, err)
	check(t, len(msgs) == 1 && string(msgs[0].Data) == "unrelated", "new slot escaped drain fence")
	require(t, msgs[0].AckSync())
	nc.Close()
	group.stopAll(true)
	group.startAll()
	for p := range uint32(4) {
		group.partitionLeader(p)
	}
	nc, js = connectNATS(t, group.nodes[2].nats)
	sub = bindNATS(t, js)
	msgs, err = sub.Fetch(1, nats.MaxWait(250*time.Millisecond))
	check(t, len(msgs) == 0 && err != nil, "recovery lost the drain fence")
	_, err = nc.Request(originalAck, []byte("+WPI"), time.Second)
	require(t, err)
	_, err = nc.Request(originalAck, []byte("+ACK"), time.Second)
	require(t, err)
	group.waitMove(0, move, 11)
	msgs, err = sub.Fetch(1, nats.MaxWait(natsWait))
	require(t, err)
	check(t, len(msgs) == 1 && string(msgs[0].Data) == "after cutover" && msgs[0].Subject == "work.0.order-42.paid", "wrong target delivery")
	require(t, msgs[0].AckSync())
	pub, err = js.Publish(subject, []byte("before cutover"), nats.MsgId("original"))
	require(t, err)
	expectPubAck(t, pub, oldSeq, true)
}

func TestNATSLegacyPartitionSplit(t *testing.T) {
	// A nonzero old partition distinguishes raw legacy sequences from composite sequences.
	group := newConfiguredCluster(t, true, clusterConfig{initialBinary: os.Getenv("STREAMD_LEGACY_PATH"), args: []string{
		"--cluster_mode=raft", "--raft_role=queue", "--port=0",
		"--stream_partition=2", "--stream_lease_ms=30000",
	}})
	nc, js := connectNATS(t, group.nodes[group.partitionLeader(2)].nats)
	publish := func() *nats.PubAck {
		t.Helper()
		pub, err := js.Publish(natsSubject, []byte("legacy"), nats.MsgId("{0}"))
		require(t, err)
		return pub
	}
	expectPubAck(t, publish(), 1, false)
	msgs, err := bindNATS(t, js).Fetch(1)
	require(t, err)
	oldAck := msgs[0].Reply
	nc.Close()
	group.stopAll(true)
	group.config.args = append(group.config.args, "--stream_partitions=2", "--stream_admin_password="+moveCredential)
	group.startAll()
	group.partitionLeader(2)
	group.partitionLeader(3)
	nc, js = connectNATS(t, group.nodes[0].nats)
	legacy, err := js.GetMsg(natsStream, 1)
	require(t, err)
	check(t, legacy.Sequence == 1 && string(legacy.Data) == "legacy", "legacy sequence lookup %+v", legacy)
	_, err = js.GetMsg(natsStream, uint64(2)<<48|1)
	check(t, errors.Is(err, nats.ErrMsgNotFound), "legacy sequence gained an alias")
	expectPubAck(t, publish(), 1, true)
	move := slotMove{newID(), 13907, 2, 3, 1}
	group.waitMove(2, move, 5)
	expectPubAck(t, publish(), 1, true)
	pub, err := js.Publish(natsSubject, []byte("new"), nats.MsgId("post-split:{0}"))
	require(t, err)
	expectPubAck(t, pub, uint64(3)<<48|1, false)
	sub := bindNATS(t, js)
	msgs, err = sub.Fetch(1, nats.MaxWait(300*time.Millisecond))
	check(t, len(msgs) == 0 && err != nil, "new owner delivered across legacy lease")
	_, err = nc.Request(oldAck, []byte("+ACK"), time.Second)
	require(t, err)
	group.waitMove(2, move, 11)
	msgs, err = sub.Fetch(1)
	require(t, err)
	check(t, len(msgs) == 1 && string(msgs[0].Data) == "new", "missing target delivery")
	require(t, msgs[0].AckSync())
	group.waitMove(2, slotMove{newID(), 13907, 3, 2, 2}, 11)
	expectPubAck(t, publish(), 1, true)
	pub, err = js.Publish(natsSubject, []byte("new"), nats.MsgId("post-split:{0}"))
	require(t, err)
	expectPubAck(t, pub, uint64(3)<<48|1, true)
}

func TestNATSBucketConsumerAcrossMove(t *testing.T) {
	group := newConfiguredCluster(t, true, clusterConfig{args: []string{
		"--stream_partitions=4", "--stream_nats_bucket_consumers",
		"--stream_nats_mapping=orders.*.*=work.{{partition(4,1)}}.{{wildcard(1)}}.{{wildcard(2)}}",
		"--stream_admin_password=" + moveCredential,
	}})
	for p := range uint32(4) {
		group.partitionLeader(p)
	}
	nc, js := connectNATS(t, group.nodes[1].nats)
	bind := func(bucket int) *nats.Subscription {
		t.Helper()
		durable := fmt.Sprintf("WORKERS-%d", bucket)
		sub, err := js.PullSubscribe(fmt.Sprintf("work.%d.>", bucket), durable, nats.Bind(natsStream, durable))
		require(t, err)
		return sub
	}
	bucket := bind(0)
	// FNV-1a("a") % 4 = 0 and FNV-1a("b") % 4 = 1.
	_, err := js.Publish("orders.b.created", []byte("other bucket"))
	require(t, err)
	msgs, err := bucket.Fetch(1, nats.MaxWait(200*time.Millisecond))
	check(t, len(msgs) == 0 && err != nil, "bucket zero took bucket one")
	_, err = js.Publish("orders.a.created", []byte("own bucket"))
	require(t, err)
	msgs, err = bucket.Fetch(1)
	require(t, err)
	meta, err := msgs[0].Metadata()
	require(t, err)
	check(t, meta.Consumer == "WORKERS-0" && msgs[0].Subject == "work.0.a.created", "bucket metadata %+v, subject %s", meta, msgs[0].Subject)
	require(t, msgs[0].AckSync())
	group.waitMove(0, slotMove{newID(), 13907, 3, 1, 1}, 11)
	nc.Close()
	group.stopAll(true)
	group.config.args[0] = "--stream_partitions=6"
	group.startAll()
	for p := range uint32(6) {
		group.partitionLeader(p)
	}
	_, js = connectNATS(t, group.nodes[2].nats)
	bucket = bind(0)
	pub, err := js.Publish("orders.a.created", []byte("after move"))
	require(t, err)
	check(t, pub.Sequence>>48 == 1, "moved bucket published to %d", pub.Sequence>>48)
	msgs, err = bucket.Fetch(1)
	require(t, err)
	check(t, msgs[0].Subject == "work.0.a.created" && string(msgs[0].Data) == "after move", "wrong moved delivery")
	require(t, msgs[0].AckSync())
	msgs, err = bind(1).Fetch(1)
	require(t, err)
	check(t, string(msgs[0].Data) == "other bucket", "other bucket lost its message")
	require(t, msgs[0].AckSync())
}

func TestNATSRedisPrefixTag(t *testing.T) {
	group := newConfiguredCluster(t, true, clusterConfig{args: []string{
		"--stream_partitions=4", "--locktag_prefix=bull", "--locktag_delimiter=:",
	}})
	for p := range uint32(4) {
		group.partitionLeader(p)
	}
	_, js := connectNATS(t, group.nodes[0].nats)
	for i, subject := range []string{"work.tasks.bull:queue:created", "work.tasks.bull:queue:paid"} {
		pub, err := js.Publish(subject, []byte(subject), nats.MsgId(subject))
		require(t, err)
		expectPubAck(t, pub, uint64(3)<<48|uint64(i+1), false) // CRC16("queue") maps to slot 13011.
	}
	leader := group.partitionLeader(3)
	client := group.partitionClient(leader, 3)
	id := newID()
	key := "bull:queue:native"
	b := be.AppendUint64(append([]byte(nil), client.resource...), 1)
	b = append(be.AppendUint16(b, uint16(len(key))), key...)
	b = append(b, client.enqueuePayload(id, []byte("native"))[len(client.resource):]...)
	r, err := client.call(enqueueKeyOp, b)
	require(t, err)
	check(t, r.code == ok, "tagged native enqueue %+v", r)
	expectSequences(t, r.body, 3)
}

func TestNATSSlotMoveReceiptCapacity(t *testing.T) {
	args := append(receiptArgs(4000, 4000, 1), "--stream_partitions=4", "--stream_admin_password="+moveCredential)
	group := newConfiguredCluster(t, true, clusterConfig{args: args})
	for p := range uint32(4) {
		group.partitionLeader(p)
	}
	_, js := connectNATS(t, group.nodes[0].nats)
	before, err := js.Publish("work.tasks.{0}.before", []byte("old"), nats.MsgId("old"))
	require(t, err)
	_, err = js.Publish("work.tasks.{bar}.block", []byte("full target"), nats.MsgId("block"))
	require(t, err)
	msgs, err := bindNATS(t, js).Fetch(2)
	require(t, err)
	check(t, len(msgs) == 2, "expected both slots to be ready")
	for _, m := range msgs {
		require(t, m.AckSync())
	}
	// Both groups have used the only enqueue receipt. A partial import must never strand the source.
	move := slotMove{newID(), 13907, 3, 1, 1}
	group.waitMove(0, move, 15)
	old, err := js.Publish("work.tasks.{0}.before", []byte("old"), nats.MsgId("old"))
	require(t, err)
	expectPubAck(t, old, before.Sequence, true)
	// Wait for both original windows to expire, then transfer an empty slot with a fresh generation.
	eventually(t, 8*time.Second, "expired target receipt", func() bool {
		pub, err := js.Publish("work.tasks.{bar}.block", []byte("full target"), nats.MsgId("block"))
		return err == nil && !pub.Duplicate
	})
	group.waitMove(0, slotMove{newID(), 13907, 3, 1, 2}, 11)
}

func TestNATSMovedReceiptExpiresOnOriginalClock(t *testing.T) {
	args := append(receiptArgs(2000, 2000, 8), "--stream_partitions=4", "--stream_admin_password="+moveCredential)
	group := newConfiguredCluster(t, true, clusterConfig{args: args})
	for p := range uint32(4) {
		group.partitionLeader(p)
	}
	_, js := connectNATS(t, group.nodes[1].nats)
	const subject = "work.tasks.{0}.expiry"
	publish := func() *nats.PubAck {
		p, err := js.Publish(subject, []byte("payload"), nats.MsgId("timed"))
		require(t, err)
		return p
	}
	first := publish()
	msgs, err := bindNATS(t, js).Fetch(1)
	require(t, err)
	require(t, msgs[0].AckSync())
	group.waitMove(0, slotMove{newID(), 13907, 3, 1, 1}, 11)
	expectPubAck(t, publish(), first.Sequence, true)
	eventually(t, 6*time.Second, "original clock expires an exported receipt", func() bool {
		p := publish()
		if p.Duplicate {
			return false
		}
		check(t, p.Sequence>>48 == 1, "new receipt came from %d", p.Sequence>>48)
		return true
	})
}
