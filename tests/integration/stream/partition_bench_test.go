// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// Run explicitly with STREAM_BENCH=publish or e2e and STREAM_BENCH_PARTITIONS=1,4 or 8.
// The 64 producers/consumers share 16 connections per role. All profiles use durable PubAck
// and E2E includes the time from publish through a successful AckSync. Set TMPDIR to the
// filesystem under test: testing.T.TempDir puts all three voters' data directories there.
func TestPartitionBenchmark(t *testing.T) {
	mode := os.Getenv("STREAM_BENCH")
	if mode == "" {
		t.Skip("set STREAM_BENCH to run the partition benchmark")
	}
	check(t, mode == "publish" || mode == "e2e", "unknown benchmark %q", mode)
	n, err := strconv.Atoi(os.Getenv("STREAM_BENCH_PARTITIONS"))
	require(t, err)
	check(t, n == 1 || n == 4 || n == 8, "invalid partition count %d", n)
	duration := time.Minute
	if d := os.Getenv("STREAM_BENCH_DURATION"); d != "" {
		duration, err = time.ParseDuration(d)
		require(t, err)
	}
	// The older queue binary requires the explicit queue role.
	args := []string{"--cluster_mode=raft", "--raft_role=queue", "--port=0", "--stream_max_inflight=2048",
		"--stream_lease_ms=30000", "--stream_max_log_bytes=34359738368"}
	if n > 1 {
		args = append(args, fmt.Sprintf("--stream_partitions=%d", n))
	}
	c := newConfiguredCluster(t, true, clusterConfig{args: args})
	t.Logf("queue storage on voter 0: %s", c.nodes[0].dir)
	leaders := make([]int, n)
	for p := range n {
		leaders[p] = c.partitionLeader(uint32(p))
	}
	connection := func(i int) nats.JetStreamContext {
		node := leaders[0]
		if n > 1 {
			node = i % replicas
		}
		_, js := connectNATS(t, c.nodes[node].nats)
		return js
	}

	var producers, workers sync.WaitGroup
	var published, acknowledged atomic.Uint64
	outstanding := make(chan struct{}, 4096)
	start := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errs := make(chan error, 1)
	fail := func(err error) {
		select {
		case errs <- err:
		default:
		}
		cancel()
	}
	var begin, warm, end time.Time
	var pubLatency, e2eLatency [64][]time.Duration
	for i := range 16 {
		js := connection(i)
		for j := range 4 {
			index := 4*i + j
			producers.Add(1)
			go func() {
				defer producers.Done()
				<-start
				body := make([]byte, 128)
				for sequence := uint64(0); time.Now().Before(end) && ctx.Err() == nil; sequence++ {
					if mode == "e2e" {
						select {
						case outstanding <- struct{}{}:
						case <-ctx.Done():
							return
						}
					}
					began := time.Now()
					if !began.Before(end) {
						if mode == "e2e" {
							<-outstanding
						}
						return
					}
					binary.BigEndian.PutUint64(body, uint64(began.UnixNano()))
					_, err := js.Publish(natsSubject, body, nats.MsgId(fmt.Sprintf("%d-%d", index, sequence)))
					if err != nil {
						fail(fmt.Errorf("publish worker %d: %w", index, err))
						return
					}
					published.Add(1)
					done := time.Now()
					if !done.Before(warm) && done.Before(end) {
						pubLatency[index] = append(pubLatency[index], done.Sub(began))
					}
				}
			}()
		}
	}
	if mode == "e2e" {
		for i := range 16 {
			js := connection(i)
			for j := range 4 {
				index := 4*i + j
				sub := bindNATS(t, js)
				workers.Add(1)
				go func() {
					defer workers.Done()
					<-start
					for ctx.Err() == nil {
						msgs, err := sub.Fetch(8, nats.MaxWait(2*time.Second))
						if err != nil && err != nats.ErrTimeout {
							if ctx.Err() == nil {
								fail(fmt.Errorf("fetch worker %d: %w", index, err))
							}
							return
						}
						for _, msg := range msgs {
							if err := msg.AckSync(); err != nil {
								fail(fmt.Errorf("ack worker %d: %w", index, err))
								return
							}
							done := time.Now()
							acknowledged.Add(1)
							if !done.Before(warm) && done.Before(end) {
								e2eLatency[index] = append(e2eLatency[index], done.Sub(time.Unix(0, int64(binary.BigEndian.Uint64(msg.Data)))))
							}
							<-outstanding
						}
					}
				}()
			}
		}
	}
	begin = time.Now()
	warm = begin.Add(min(10*time.Second, duration/6))
	end = begin.Add(duration)
	close(start)
	producers.Wait()
	backlog := int64(published.Load()) - int64(acknowledged.Load())
	cancel()
	workers.Wait()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	seconds := end.Sub(warm).Seconds()
	report := func(label string, samples [64][]time.Duration) {
		var all []time.Duration
		for _, s := range samples {
			all = append(all, s...)
		}
		check(t, len(all) > 0, "no %s observations", label)
		slices.Sort(all)
		t.Logf("sample,%s,%d,%s,%.1f,%.3f,%d,%v", mode, n, label, float64(len(all))/seconds,
			float64(all[len(all)*99/100])/float64(time.Millisecond), backlog, leaders)
	}
	report("puback", pubLatency)
	if mode == "e2e" {
		report("acksync", e2eLatency)
	}
}
