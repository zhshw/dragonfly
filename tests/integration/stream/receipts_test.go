// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func receiptArgs(enqueueMS, ackMS, limit int) []string {
	return []string{
		fmt.Sprintf("--stream_enqueue_receipt_ms=%d", enqueueMS),
		fmt.Sprintf("--stream_ack_receipt_ms=%d", ackMS),
		fmt.Sprintf("--stream_max_enqueue_receipts=%d", limit),
		fmt.Sprintf("--stream_max_ack_receipts=%d", limit),
	}
}

func receiptMessage(id string, data string) *nats.Msg {
	msg := nats.NewMsg(natsSubject)
	msg.Header.Set(nats.MsgIdHdr, id)
	msg.Data = []byte(data)
	return msg
}

func isQueueFull(err error) bool {
	var api *nats.APIError
	return errors.As(err, &api) && api.ErrorCode == 10047
}

// The queue emits a single data record per Kafka batch. A poll can meet a partially written
// tail, so retain only complete records. Snapshot payload chunks use the same batch format.
func queueRecordValues(data []byte) [][]byte {
	const headerBytes = 61
	var values [][]byte
	for len(data) >= headerBytes {
		length := int(be.Uint32(data[8:])) + 12
		if length <= headerBytes || length > len(data) {
			break
		}
		batch := data[:length]
		data = data[length:]
		if be.Uint16(batch[21:])&0x20 != 0 {
			continue
		}
		wire := bytes.NewReader(batch[headerBytes:])
		size, err := binary.ReadVarint(wire)
		if err != nil || size != int64(wire.Len()) {
			break
		}
		if _, err = wire.ReadByte(); err != nil {
			break
		}
		bad := false
		for range 2 {
			if _, err = binary.ReadVarint(wire); err != nil {
				bad = true
				break
			}
		}
		if bad {
			break
		}
		key, err := binary.ReadVarint(wire)
		if err != nil || key != -1 {
			break
		}
		value, err := binary.ReadVarint(wire)
		if err != nil || value < 0 || value >= int64(wire.Len()) {
			break
		}
		start := length - wire.Len()
		values = append(values, batch[start:start+int(value)])
	}
	return values
}

func hasReceiptPrune(t *testing.T, n *node) bool {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(partitionDir(n), "*.log"))
	require(t, err)
	for _, file := range files {
		batches, err := os.ReadFile(file)
		require(t, err)
		for _, value := range queueRecordValues(batches) {
			if len(value) == 10 && value[0] == 1 && value[1] == 8 {
				return true
			}
		}
	}
	return false
}

func TestNATSReceiptWindowsAcrossElections(t *testing.T) {
	group := newCluster(t, true)
	leader := group.leader()
	nc, js := connectNATS(t, group.nodes[leader].nats)
	a, b := receiptMessage("receipt-a", "a"), receiptMessage("receipt-b", "b")
	for i, msg := range []*nats.Msg{a, b} {
		ack, err := js.PublishMsg(msg)
		require(t, err)
		expectPubAck(t, ack, uint64(i+1), false)
	}
	first, _ := pullOne(t, bindNATS(t, js), 1, 1, a.Data)
	require(t, first.AckSync())
	nc.Close()

	// Upgrade a populated partition. It already has one terminal receipt and one live task.
	group.stopAll(true)
	group.config.args = receiptArgs(1200, 1500, 2)
	group.startAll()
	leader = group.leader()
	nc, js = connectNATS(t, group.nodes[leader].nats)
	replayAck := func(js nats.JetStreamContext) *nats.Msg {
		return &nats.Msg{Sub: bindNATS(t, js), Reply: first.Reply}
	}
	require(t, replayAck(js).AckSync())
	ack, err := js.PublishMsg(a)
	require(t, err)
	expectPubAck(t, ack, 1, true)
	_, err = js.PublishMsg(receiptMessage("receipt-a", "different body"))
	var conflict *nats.APIError
	check(t, errors.As(err, &conflict) && conflict.ErrorCode == 10071,
		"same ID with different body returned %v", err)
	_, err = js.Publish(natsSubject, []byte("no room"))
	check(t, isQueueFull(err), "full receipt table returned %v", err)

	// The leader writes a prune to its log with both followers frozen. It cannot commit.
	func() {
		for i := range group.nodes {
			if i == leader {
				continue
			}
			process := group.nodes[i].process
			require(t, process.Signal(syscall.SIGSTOP))
			defer func() { require(t, process.Signal(syscall.SIGCONT)) }()
		}
		eventually(t, 2*time.Second, "an uncommitted receipt prune in the isolated leader log", func() bool {
			return hasReceiptPrune(t, &group.nodes[leader])
		})
		group.stop(leader, true)
		nc.Close()
	}()

	newLeader := group.leader()
	_, js = connectNATS(t, group.nodes[newLeader].nats)
	ack, err = js.PublishMsg(a)
	require(t, err)
	expectPubAck(t, ack, 1, true)
	oldAck := replayAck(js)
	require(t, oldAck.AckSync())

	eventually(t, 6*time.Second, "a committed ACK receipt prune", func() bool {
		// The SDK marks each successfully acknowledged Msg locally. Use a fresh request.
		retry := nats.Msg{Sub: oldAck.Sub, Reply: oldAck.Reply}
		err := retry.AckSync()
		check(t, err == nil || errors.Is(err, nats.ErrNoResponders), "ACK retry error = %v", err)
		return errors.Is(err, nats.ErrNoResponders)
	})
	ack, err = js.PublishMsg(a)
	require(t, err)
	expectPubAck(t, ack, 3, false)

	// A live task keeps its ACK reservation after its enqueue receipt has expired.
	sub := bindNATS(t, js)
	second, _ := pullOne(t, sub, 2, 1, b.Data)
	require(t, second.AckSync())
	group.start(leader)
	eventually(t, 12*time.Second, "the old leader to catch up", func() bool {
		client, err := dialStream(group.nodes[leader].stream, group.queue, 500*time.Millisecond)
		if err != nil {
			return false
		}
		defer client.Close()
		info, err := client.info()
		return err == nil && info.readyCount == 1
	})
	group.stop(newLeader, true)
	leader = group.leader()
	_, js = connectNATS(t, group.nodes[leader].nats)
	err = replayAck(js).AckSync()
	check(t, errors.Is(err, nats.ErrNoResponders), "expired ACK reappeared after election: %v", err)

	group.stopAll(true)
	group.config.args = nil
	group.startAll()
	leader = group.leader()
	_, js = connectNATS(t, group.nodes[leader].nats)
	err = replayAck(js).AckSync()
	check(t, errors.Is(err, nats.ErrNoResponders), "expired ACK reappeared after restart: %v", err)
	sub = bindNATS(t, js)
	third, _ := pullOne(t, sub, 3, 1, a.Data)
	require(t, third.AckSync())
}

func checkSnapshotReceiptCounts(t *testing.T, file []byte, limit uint64) {
	t.Helper()
	image := bytes.Join(queueRecordValues(file), nil)
	check(t, bytes.HasPrefix(image, []byte("DFQS\x02")), "expected a windowed queue snapshot")
	// Skip the cluster ID, initialization record, cut and sequence fields, and policy clock.
	r := bytes.NewReader(image[5:])
	next := func(width int) uint64 {
		t.Helper()
		var value [8]byte
		_, err := io.ReadFull(r, value[8-width:])
		require(t, err)
		return be.Uint64(value[:])
	}
	skip := func(n uint64) {
		t.Helper()
		check(t, n <= uint64(r.Len()), "snapshot field overruns remaining image")
		_, err := r.Seek(int64(n), io.SeekCurrent)
		require(t, err)
	}
	skip(next(2))
	skip(next(4))
	skip(6*8 + 4*4 + 8)
	messages := next(8)
	check(t, messages <= limit, "snapshot live task count = %d", messages)
	skip(messages * 44)
	leases := next(8)
	check(t, leases <= messages, "snapshot lease count = %d for %d live tasks", leases, messages)
	skip(leases * 24)
	enqueues := next(8)
	check(t, enqueues <= limit, "snapshot enqueue receipt count = %d", enqueues)
	skip(enqueues * 66)
	acks := next(8)
	check(t, acks <= limit-messages, "snapshot ACK receipts %d exceed budget with %d live tasks", acks, messages)
	skip(acks * 24)
	check(t, r.Len() == 32, "expected just the snapshot digest after receipts")
}

func TestNATSReceiptWindowsBoundSnapshot(t *testing.T) {
	const limit = 4
	const logBudget = 128 << 10
	args := append(receiptArgs(180, 180, limit), "--raft_data_segment_bytes=2048",
		fmt.Sprintf("--stream_max_log_bytes=%d", logBudget))
	group := newConfiguredCluster(t, true, clusterConfig{args: args})
	leader := group.leader()
	_, js := connectNATS(t, group.nodes[leader].nats)
	sub := bindNATS(t, js)
	dir := partitionDir(&group.nodes[leader])
	snapshots := make(map[string]bool)

	for sequence := uint64(1); sequence <= 10*limit; sequence++ {
		msg := receiptMessage(fmt.Sprint(sequence), string(bytes.Repeat([]byte("x"), 512)))
		eventually(t, 5*time.Second, "receipt capacity to accept another publish", func() bool {
			ack, err := js.PublishMsg(msg)
			if isQueueFull(err) {
				return false
			}
			require(t, err)
			expectPubAck(t, ack, sequence, false)
			return true
		})
		delivery, _ := pullOne(t, sub, sequence, 1, msg.Data)
		require(t, delivery.AckSync())

		files, err := filepath.Glob(filepath.Join(dir, "*.checkpoint"))
		require(t, err)
		for _, path := range files {
			if snapshots[path] {
				continue
			}
			file, err := os.ReadFile(path)
			if errors.Is(err, os.ErrNotExist) {
				continue // The following compaction already replaced this snapshot.
			}
			require(t, err)
			if !bytes.HasPrefix(bytes.Join(queueRecordValues(file), nil), []byte("DFQS\x02")) {
				continue // The cut can precede receipt policy activation.
			}
			checkSnapshotReceiptCounts(t, file, limit)
			check(t, len(file) <= 4096+72*(2*limit), "checkpoint exceeded its reserved size: %d", len(file))
			snapshots[path] = true
		}
	}
	check(t, len(snapshots) >= 3, "observed only %d windowed checkpoints", len(snapshots))
}
