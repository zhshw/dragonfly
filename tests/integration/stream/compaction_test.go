// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

var snapshotBlocked = regexp.MustCompile(`Stream queue snapshot at \d+: (\d+) messages, (\d+) receipts, owner blocked (\d+) us`)

// Measures how long snapshot compaction blocks the partition owner under a large backlog.
// The snapshot image is the state at the cut, so it holds every message that was still pending
// there. The backlog and large fillers roll the first segment; consuming all but the last two
// fillers moves the protected offset into a later segment. Set STREAM_COMPACTION_MESSAGES to
// resize the backlog.
func TestCompactionBlockingWithBacklog(t *testing.T) {
	total := 20000
	if value := os.Getenv("STREAM_COMPACTION_MESSAGES"); value != "" {
		parsed, err := strconv.Atoi(value)
		require(t, err)
		total = parsed
	}
	segment := 32 << 20
	group := newConfiguredCluster(t, true, clusterConfig{
		args: []string{fmt.Sprintf("--raft_data_segment_bytes=%d", segment),
			fmt.Sprintf("--stream_max_log_bytes=%d", 2<<30), "--stream_max_inflight=1024",
			"--vmodule=queue_node=1,queue_snapshot=1"},
	})
	leader := group.leader()
	address := group.nodes[leader].nats

	body := make([]byte, 64)
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for p := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := dialNATS(address, password)
			if err != nil {
				errs <- err
				return
			}
			defer conn.Close()
			js, err := conn.JetStream(nats.MaxWait(natsWait))
			if err != nil {
				errs <- err
				return
			}
			pending := make([]nats.PubAckFuture, 0, 256)
			for i := p; i < total; i += 16 {
				future, err := js.PublishAsync(natsSubject, body)
				if err != nil {
					errs <- err
					return
				}
				pending = append(pending, future)
				if len(pending) == cap(pending) || i+16 >= total {
					for _, f := range pending {
						select {
						case <-f.Ok():
						case err := <-f.Err():
							errs <- err
							return
						}
					}
					pending = pending[:0]
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	nc, js := connectNATS(t, address)
	filler := make([]byte, 1000<<10)
	fillers := segment/len(filler) + 2
	for range fillers {
		_, err := js.Publish(natsSubject, filler)
		require(t, err)
	}

	sub := bindNATS(t, js)
	start := time.Now()
	// A pull that times out on the client may still hold leases; they expire and return later.
	for consumed := 0; consumed < total+fillers-2; {
		messages, err := sub.Fetch(128, nats.MaxWait(natsWait))
		if err != nil && !errors.Is(err, nats.ErrTimeout) {
			require(t, err)
		}
		for _, msg := range messages {
			require(t, msg.AckSync())
			consumed++
		}
	}
	t.Logf("consumed %d messages in %v", total, time.Since(start))

	var worst, messages, receipts int
	defer func() {
		if t.Failed() {
			segments, _ := filepath.Glob(filepath.Join(partitionDir(&group.nodes[leader]), "*.log"))
			t.Logf("segments: %v", segments)
		}
	}()
	eventually(t, 60*time.Second, "a backlog snapshot", func() bool {
		data, err := os.ReadFile(group.nodes[leader].log)
		require(t, err)
		for _, match := range snapshotBlocked.FindAllSubmatch(data, -1) {
			m, _ := strconv.Atoi(string(match[1]))
			r, _ := strconv.Atoi(string(match[2]))
			us, _ := strconv.Atoi(string(match[3]))
			if m >= total/2 && us > worst {
				worst, messages, receipts = us, m, r
			}
		}
		return worst > 0
	})
	t.Logf("snapshot with %d messages and %d receipts blocked the owner for %.1f ms",
		messages, receipts, float64(worst)/1000)
	if data, err := os.ReadFile(group.nodes[leader].log); err == nil {
		for _, line := range regexp.MustCompile(`Stream queue snapshot [^\n]*`).FindAll(data, -1) {
			if os.Getenv("STREAM_COMPACTION_TRACE") != "" {
				t.Log(string(line))
			}
		}
	}
	// One tenth of the 1 s election timeout.
	check(t, worst < 100000, "snapshot blocked the owner for %d us", worst)
	check(t, group.leader() == leader, "compaction caused a leader change")
	nc.Close()
}
