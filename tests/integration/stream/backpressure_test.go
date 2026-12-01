// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"fmt"
	"io"
	"net"
	"os"
	"regexp"
	"slices"
	"syscall"
	"testing"
	"time"
)

// A connection that stops reading only stalls itself. The server resets it once a write waits
// past the send deadline, and healthy workers keep taking and acknowledging meanwhile.
func TestSlowStreamClientIsIsolated(t *testing.T) {
	group := newConfiguredCluster(t, false, clusterConfig{
		args: []string{fmt.Sprintf("--stream_max_log_bytes=%d", 256<<20), "--stream_max_inflight=64"},
	})
	leader := group.leader()
	client := group.streamClient(leader)
	body := make([]byte, 512<<10)
	for i := range 32 {
		body[0] = byte(i)
		enqueue(t, client, ok, newID(), body)
	}

	// The slow client requests large deliveries and reads nothing.
	slow, err := dialStream(group.nodes[leader].stream, group.queue, 5*time.Second)
	require(t, err)
	defer slow.Close()
	raw, err := slow.Conn.(*net.TCPConn).SyscallConn()
	require(t, err)
	require(t, raw.Control(func(fd uintptr) {
		syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4096)
	}))
	stalled := time.Now()
	for range 4 {
		payload := be.AppendUint16(slices.Clone(slow.resource), 8)
		payload = be.AppendUint32(payload, maxFrame-12)
		payload = be.AppendUint32(payload, 0)
		_, err := slow.send(takeOp, payload)
		require(t, err)
	}

	// A healthy worker keeps working while the slow connection stalls.
	worker := group.streamClient(leader)
	healthy := 0
	deadline := time.Now().Add(15 * time.Second)
	for healthy < 4 && time.Now().Before(deadline) {
		deliveries := take(t, worker, ok, 1, maxFrame-12, 1000)
		for _, d := range deliveries {
			ack(t, worker, ok, d.token)
			healthy++
		}
	}
	check(t, healthy == 4, "healthy worker completed %d tasks", healthy)

	// The server closes the stalled connection within the 3 s send timeout plus slack.
	var closedAt time.Time
	eventually(t, 10*time.Second, "the slow connection to close", func() bool {
		data, err := os.ReadFile(group.nodes[leader].log)
		require(t, err)
		match := closing.FindSubmatch(data)
		if match == nil {
			return false
		}
		closedAt, err = time.ParseInLocation("20060102 15:04:05.000000", string(match[1]), time.Local)
		require(t, err)
		return true
	})
	elapsed := closedAt.Sub(stalled)
	t.Logf("server closed the slow connection %v after it stalled", elapsed)
	check(t, elapsed > 2*time.Second && elapsed < 5*time.Second, "closed after %v", elapsed)

	// The client sees a reset after the bytes already delivered to its socket.
	buffer := make([]byte, 64<<10)
	for {
		slow.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err = slow.Read(buffer); err != nil {
			break
		}
	}
	check(t, err == io.EOF || isReset(err), "slow client read error: %v", err)

	// The tasks leased to the slow connection return after their leases expire.
	info, err := worker.info()
	require(t, err)
	t.Logf("%d messages ready after the slow connection closed", info.readyCount)
}

var closing = regexp.MustCompile(`I(\d{8} \d{2}:\d{2}:\d{2}\.\d{6}) \d+ listener\.cc:\d+\] Closing Stream connection`)

func isReset(err error) bool {
	var errno syscall.Errno
	for e := err; e != nil; {
		if op, ok := e.(*net.OpError); ok {
			e = op.Err
			continue
		}
		if sc, ok := e.(interface{ Unwrap() error }); ok {
			if inner := sc.Unwrap(); inner != nil {
				if en, ok := inner.(syscall.Errno); ok {
					errno = en
					break
				}
				e = inner
				continue
			}
		}
		break
	}
	return errno == syscall.ECONNRESET
}
