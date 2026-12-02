// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	batchPublishers = 16
	batchMessages   = 40
)

// Wait for the full local record, independently of the client reply and of follower progress.
func waitForPublishRecord(t *testing.T, n *node, id [16]byte) {
	t.Helper()
	eventually(t, 2*time.Second, "the publish in the local WAL", func() bool {
		files, err := filepath.Glob(filepath.Join(partitionDir(n), "*.log"))
		require(t, err)
		for _, file := range files {
			data, err := os.ReadFile(file)
			require(t, err)
			for _, value := range queueRecordValues(data) {
				if bytes.Contains(value, id[:]) {
					return true
				}
			}
		}
		return false
	})
}

func TestPublishPipelineUncommittedPrefix(t *testing.T) {
	for _, crash := range []bool{false, true} {
		name := "resume"
		if crash {
			name = "replace-leader"
		}
		t.Run(name, func(t *testing.T) {
			group := newConfiguredCluster(t, false, clusterConfig{
				args: append(receiptArgs(60000, 60000, 2), "--stream_publish_depth=4"),
			})
			leader := group.leader()
			node := &group.nodes[leader]
			client, retry := group.streamClient(leader), group.streamClient(leader)
			paused := []*os.Process{}
			defer func() {
				for _, process := range paused {
					_ = process.Signal(syscall.SIGCONT)
				}
			}()
			for i := range group.nodes {
				if i != leader {
					process := group.nodes[i].process
					require(t, process.Signal(syscall.SIGSTOP))
					paused = append(paused, process)
				}
			}

			// B must reach its own WAL batch while A cannot get a majority.
			a, b := newID(), newID()
			aBody, bBody := []byte("first"), []byte("second")
			aCall, err := client.send(enqueueOp, client.enqueuePayload(a, aBody))
			require(t, err)
			waitForPublishRecord(t, node, a)
			bCall, err := client.send(enqueueOp, client.enqueuePayload(b, bBody))
			require(t, err)
			waitForPublishRecord(t, node, b)

			// The duplicate must wait for its receipt. A third ID must hit capacity even
			// before either publish is applied, because both in-flight batches reserve it.
			retryCall, err := retry.send(enqueueOp, retry.enqueuePayload(a, aBody))
			require(t, err)
			extraCall, err := retry.send(enqueueOp, retry.enqueuePayload(newID(), []byte("extra")))
			require(t, err)
			r, err := retry.receive()
			require(t, err)
			check(t, r.correlation == extraCall && r.code == queueFull,
				"outstanding reservations returned %+v", r)
			client.timeout = 30 * time.Millisecond
			_, err = client.receive()
			var timeout net.Error
			check(t, errors.As(err, &timeout) && timeout.Timeout(),
				"expected no confirmation without a majority, got %v", err)
			client.timeout = 7 * time.Second

			if crash {
				group.stop(leader, true)
			}
			for _, process := range paused {
				require(t, process.Signal(syscall.SIGCONT))
			}
			paused = nil
			if !crash {
				for index, id := range []uint64{aCall, bCall} {
					r, err := client.receive()
					require(t, err)
					check(t, r.correlation == id && r.code == ok, "ordered confirmation: %+v", r)
					expectSequences(t, r.body, uint64(index+1))
				}
				r, err := retry.receive()
				require(t, err)
				check(t, r.correlation == retryCall && r.code == ok, "duplicate confirmation: %+v", r)
				expectSequences(t, r.body, 1)
			} else {
				// Neither minority write can survive on the elected pair. Their offsets can
				// be reused without the old leader confirming anything from the old term.
				client = group.streamClient(group.leader())
				expectSequences(t, enqueue(t, client, ok, a, aBody), 1)
				expectSequences(t, enqueue(t, client, ok, b, bBody), 2)
				group.start(leader)
				eventually(t, 8*time.Second, "the restarted replica applying the confirmed prefix", func() bool {
					replica, err := dialStream(node.stream, group.queue, 300*time.Millisecond)
					if err != nil {
						return false
					}
					defer replica.Close()
					info, err := replica.info()
					return err == nil && info.role == 1 && info.readyCount == 2
				})
			}
			enqueue(t, client, idempotencyConflict, a, []byte("wrong body"))
			deliveries := take(t, client, ok, 2, maxFrame, 0)
			check(t, len(deliveries) == 2 && deliveries[0].seq == 1 && deliveries[1].seq == 2 &&
				bytes.Equal(deliveries[0].body, aBody) && bytes.Equal(deliveries[1].body, bBody),
				"unexpected deliveries: %+v", deliveries)
		})
	}
}

// Concurrent publishers share partition batches. Every sequence is assigned once, the
// consumer receives every body once, and a leader failover keeps the committed results.
func TestNATSBatchedCommits(t *testing.T) {
	group := newConfiguredCluster(t, true, clusterConfig{
		args: []string{"--stream_max_inflight=128", fmt.Sprintf("--stream_max_log_bytes=%d", 64<<20)},
	})
	leader := group.leader()
	address := group.nodes[leader].nats

	type published struct {
		id       string
		sequence uint64
	}
	results := make(chan published, batchPublishers*batchMessages)
	errs := make(chan error, batchPublishers)
	var latencies []time.Duration
	var mu sync.Mutex
	start := time.Now()
	var wg sync.WaitGroup
	for p := range batchPublishers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			nc, err := dialNATS(address, password)
			if err != nil {
				errs <- err
				return
			}
			defer nc.Close()
			js, err := nc.JetStream(nats.MaxWait(natsWait))
			if err != nil {
				errs <- err
				return
			}
			for i := range batchMessages {
				msg := nats.NewMsg(natsSubject)
				msg.Header.Set(nats.MsgIdHdr, fmt.Sprintf("batch-%d-%d", p, i))
				msg.Data = []byte(msg.Header.Get(nats.MsgIdHdr))
				began := time.Now()
				ack, err := js.PublishMsg(msg)
				if err != nil {
					errs <- fmt.Errorf("publisher %d message %d: %w", p, i, err)
					return
				}
				mu.Lock()
				latencies = append(latencies, time.Since(began))
				mu.Unlock()
				results <- published{string(msg.Data), ack.Sequence}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	close(results)
	bodies := map[uint64]string{}
	for r := range results {
		previous, duplicate := bodies[r.sequence]
		check(t, !duplicate, "sequence %d assigned to %q and %q", r.sequence, previous, r.id)
		bodies[r.sequence] = r.id
	}
	const total = batchPublishers * batchMessages
	check(t, len(bodies) == total, "published %d sequences, want %d", len(bodies), total)
	for sequence := uint64(1); sequence <= total; sequence++ {
		_, found := bodies[sequence]
		check(t, found, "missing sequence %d", sequence)
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	t.Logf("published %d messages from %d connections in %v (%.0f msg/s), P50 %v, P99 %v",
		total, batchPublishers, elapsed, float64(total)/elapsed.Seconds(),
		latencies[len(latencies)/2], latencies[len(latencies)*99/100])

	// Pull and acknowledge half of the messages from several connections concurrently.
	acked := map[uint64]bool{}
	var ackMu sync.Mutex
	pullErrs := make(chan error, 4)
	var pulled sync.WaitGroup
	for range 4 {
		pulled.Add(1)
		go func() {
			defer pulled.Done()
			nc, err := dialNATS(address, password)
			if err != nil {
				pullErrs <- err
				return
			}
			defer nc.Close()
			js, err := nc.JetStream(nats.MaxWait(natsWait))
			if err != nil {
				pullErrs <- err
				return
			}
			sub, err := js.PullSubscribe(natsSubject, natsConsumer, nats.Bind(natsStream, natsConsumer))
			if err != nil {
				pullErrs <- err
				return
			}
			for {
				ackMu.Lock()
				done := len(acked) >= total/2
				ackMu.Unlock()
				if done {
					return
				}
				messages, err := sub.Fetch(8, nats.MaxWait(time.Second))
				if err != nil && !errors.Is(err, nats.ErrTimeout) {
					pullErrs <- err
					return
				}
				for _, msg := range messages {
					meta, err := msg.Metadata()
					if err != nil {
						pullErrs <- err
						return
					}
					if meta.Sequence.Consumer != meta.Sequence.Stream {
						pullErrs <- fmt.Errorf("first delivery of stream sequence %d has consumer sequence %d",
							meta.Sequence.Stream, meta.Sequence.Consumer)
						return
					}
					if string(msg.Data) != bodies[meta.Sequence.Stream] {
						pullErrs <- fmt.Errorf("sequence %d body %q, want %q", meta.Sequence.Stream,
							msg.Data, bodies[meta.Sequence.Stream])
						return
					}
					if err := msg.AckSync(); err != nil {
						pullErrs <- fmt.Errorf("ack sequence %d: %w", meta.Sequence.Stream, err)
						return
					}
					ackMu.Lock()
					duplicate := acked[meta.Sequence.Stream]
					acked[meta.Sequence.Stream] = true
					ackMu.Unlock()
					if duplicate {
						pullErrs <- fmt.Errorf("sequence %d acknowledged twice", meta.Sequence.Stream)
						return
					}
				}
			}
		}()
	}
	pulled.Wait()
	close(pullErrs)
	for err := range pullErrs {
		t.Fatal(err)
	}

	// Publish while the leader crashes. Each retry with the original ID must keep one sequence.
	nc, js := connectNATS(t, address)
	inflight := make(chan error, 1)
	go func() {
		for i := range 64 {
			msg := nats.NewMsg(natsSubject)
			msg.Header.Set(nats.MsgIdHdr, fmt.Sprintf("failover-%d", i))
			msg.Data = []byte(msg.Header.Get(nats.MsgIdHdr))
			if _, err := js.PublishMsg(msg); err != nil {
				inflight <- nil
				return
			}
		}
		inflight <- nil
	}()
	time.Sleep(20 * time.Millisecond)
	group.stop(leader, true)
	nc.Close()
	<-inflight
	group.start(leader)

	leader = group.leader()
	_, js = connectNATS(t, group.nodes[leader].nats)
	failover := map[uint64]string{}
	for i := range 64 {
		msg := nats.NewMsg(natsSubject)
		msg.Header.Set(nats.MsgIdHdr, fmt.Sprintf("failover-%d", i))
		msg.Data = []byte(msg.Header.Get(nats.MsgIdHdr))
		ack, err := js.PublishMsg(msg)
		require(t, err)
		_, used := bodies[ack.Sequence]
		previous, reused := failover[ack.Sequence]
		check(t, !used && !reused, "failover sequence %d reused (%q)", ack.Sequence, previous)
		failover[ack.Sequence] = string(msg.Data)
		bodies[ack.Sequence] = string(msg.Data)
	}

	// Every message that was not acknowledged is delivered with its original body.
	sub := bindNATS(t, js)
	remaining := map[uint64]bool{}
	for sequence := range bodies {
		if !acked[sequence] {
			remaining[sequence] = true
		}
	}
	deadline := time.Now().Add(20 * time.Second)
	for len(remaining) > 0 && time.Now().Before(deadline) {
		messages, err := sub.Fetch(32, nats.MaxWait(time.Second))
		if err != nil && !errors.Is(err, nats.ErrTimeout) {
			require(t, err)
		}
		for _, msg := range messages {
			meta, err := msg.Metadata()
			require(t, err)
			sequence := meta.Sequence.Stream
			check(t, !acked[sequence], "acknowledged sequence %d delivered again", sequence)
			check(t, string(msg.Data) == bodies[sequence], "sequence %d body %q, want %q",
				sequence, msg.Data, bodies[sequence])
			require(t, msg.AckSync())
			delete(remaining, sequence)
		}
	}
	missing := slices.Sorted(func(yield func(uint64) bool) {
		for sequence := range remaining {
			if !yield(sequence) {
				return
			}
		}
	})
	check(t, len(missing) == 0, "messages never delivered: %v", missing)
}
