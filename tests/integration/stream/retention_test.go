// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

const queuePartitionDir = "__dragonfly_queue-0"

func partitionDir(n *node) string {
	return filepath.Join(n.dir, queuePartitionDir)
}

func armRetentionPause(t *testing.T, n *node, boundary byte) {
	t.Helper()
	require(t, os.WriteFile(filepath.Join(partitionDir(n), ".stream-retention-pause"), []byte{boundary}, 0600))
}

func waitForRetentionPause(t *testing.T, n *node) string {
	t.Helper()
	process := n.process
	t.Cleanup(func() { process.Signal(syscall.SIGCONT) })
	var file []byte
	eventually(t, 10*time.Second, "the queue retention crash boundary", func() bool {
		file, _ = os.ReadFile(filepath.Join(partitionDir(n), ".stream-retention-paused"))
		if len(file) == 0 {
			return false
		}
		status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", n.process.Pid))
		require(t, err)
		return bytes.Contains(status, []byte("State:\tT"))
	})
	return string(file)
}

func waitRemoved(t *testing.T, path string) {
	t.Helper()
	eventually(t, 10*time.Second, "removal of "+filepath.Base(path), func() bool {
		_, err := os.Stat(path)
		return errors.Is(err, os.ErrNotExist)
	})
}

func TestNATSLogReclamation(t *testing.T) {
	library := filepath.Join(t.TempDir(), "retention_pause.so")
	output, err := exec.Command("cc", "-shared", "-fPIC", "-Wall", "-Werror",
		"-o", library, "testdata/retention_pause.c", "-ldl").CombinedOutput()
	check(t, err == nil, "build retention fault helper: %v\n%s", err, output)

	for _, test := range []struct {
		name     string
		boundary byte
		lagging  bool
	}{
		{"before_log_start_publication", 'p', false},
		{"after_log_start_publication", 's', true},
	} {
		t.Run(test.name, func(t *testing.T) {
			group := newConfiguredCluster(t, true, clusterConfig{
				args: []string{"--raft_data_segment_bytes=131072"},
				env:  []string{"LD_PRELOAD=" + library},
			})
			leader := group.leader()
			lagging := (leader + 1) % replicas
			oldSegment := "00000000000000000000.log"
			if test.lagging {
				eventually(t, 5*time.Second, "offline replica's initial log", func() bool {
					_, err := os.Stat(filepath.Join(partitionDir(&group.nodes[lagging]), oldSegment))
					return err == nil
				})
				group.stop(lagging, true)
			}

			nc, js := connectNATS(t, group.nodes[leader].nats)
			body := bytes.Repeat([]byte{0, 1, 0xff}, 64<<10)
			anchor := nats.NewMsg(natsSubject)
			anchor.Header.Set(nats.MsgIdHdr, "retention-anchor")
			anchor.Data = body
			ack, err := js.PublishMsg(anchor)
			require(t, err)
			expectPubAck(t, ack, 1, false)

			dir := partitionDir(&group.nodes[leader])
			waitRemoved(t, filepath.Join(dir, oldSegment))
			segments, err := filepath.Glob(filepath.Join(dir, "*.log"))
			require(t, err)
			var anchorSegment string
			for _, file := range segments {
				info, err := os.Stat(file)
				require(t, err)
				if info.Size() >= int64(len(body)) {
					anchorSegment = file
					break
				}
			}
			check(t, anchorSegment != "", "oldest task must retain its body segment")
			check(t, group.leader() == leader, "leader changed before filling the queue")

			var count uint64
			for count = 1; count < 20; count++ {
				ack, err := js.Publish(natsSubject, body)
				if err != nil {
					var api *nats.APIError
					check(t, errors.As(err, &api) && api.ErrorCode == 10047, "queue-full error = %v", err)
					break
				}
				expectPubAck(t, ack, count+1, false)
			}
			check(t, count >= 3 && count < 20, "expected several messages before queue full, got %d", count)

			// Keep the other messages Ready while acknowledging the oldest leased body.
			msg, _ := pullOne(t, bindNATS(t, js), 1, 1, body)
			armRetentionPause(t, &group.nodes[leader], test.boundary)
			acked := make(chan error, 1)
			go func() { acked <- msg.AckSync() }()
			pausedFile := waitForRetentionPause(t, &group.nodes[leader])
			if test.boundary == 's' {
				check(t, pausedFile == filepath.Base(anchorSegment),
					"paused before unlinking %q, want oldest body segment %q", pausedFile, anchorSegment)
			}
			_, err = os.Stat(anchorSegment)
			require(t, err)

			group.stop(leader, true)
			nc.Close()
			<-acked
			group.start(leader)
			var newLeader = group.leader()
			_, js = connectNATS(t, group.nodes[newLeader].nats)
			waitRemoved(t, anchorSegment)
			sub := bindNATS(t, js)
			receipt := nats.Msg{Sub: sub, Reply: msg.Reply}
			require(t, receipt.AckSync())
			ack, err = js.PublishMsg(anchor)
			require(t, err)
			expectPubAck(t, ack, 1, true)
			ack, err = js.Publish(natsSubject, body)
			require(t, err)
			expectPubAck(t, ack, count+1, false)

			if test.lagging {
				// Arm the stopped replica before starting it and intercept its first
				// segment unlink during snapshot installation, before its next Fetch.
				n := &group.nodes[lagging]
				armRetentionPause(t, n, 's')
				group.start(lagging)
				check(t, waitForRetentionPause(t, n) == oldSegment, "expected snapshot reset of the offline replica")
				snapshots, err := filepath.Glob(filepath.Join(partitionDir(n), "*.checkpoint"))
				require(t, err)
				check(t, len(snapshots) == 1, "offline replica snapshot files = %v", snapshots)
				cutSegment := filepath.Join(partitionDir(n), filepath.Base(snapshots[0])[:20]+".log")
				info, err := os.Stat(cutSegment)
				require(t, err)
				check(t, info.Size() == 0, "offline replica received bytes past the snapshot cut")
				group.stop(lagging, true)
				group.start(lagging)

				eventually(t, 10*time.Second, "snapshot tail replay on the offline replica", func() bool {
					client, err := dialStream(n.stream, group.queue, 500*time.Millisecond)
					if err != nil {
						return false
					}
					defer client.Close()
					info, err := client.info()
					return err == nil && info.readyCount == count
				})
				group.stop(newLeader, true)
				newLeader = group.leader()
				_, js = connectNATS(t, group.nodes[newLeader].nats)
				sub = bindNATS(t, js)
				receipt = nats.Msg{Sub: sub, Reply: msg.Reply}
				require(t, receipt.AckSync())
				ack, err = js.PublishMsg(anchor)
				require(t, err)
				expectPubAck(t, ack, 1, true)
			}

			for sequence := uint64(2); sequence <= count+1; sequence++ {
				delivery, _ := pullOne(t, sub, sequence, 1, body)
				require(t, delivery.AckSync())
			}
			messages, err := sub.Fetch(1, nats.MaxWait(300*time.Millisecond))
			check(t, errors.Is(err, nats.ErrTimeout) && len(messages) == 0,
				"expected an empty recovered queue, got %d deliveries and %v", len(messages), err)
		})
	}
}
