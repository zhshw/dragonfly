// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Nodes disagree by an hour of wall-clock time. Leases still expire after the lease
// duration, across a failover between leaders with opposite clock offsets.
func TestLeaseClockIgnoresWallClockSkew(t *testing.T) {
	library := filepath.Join(t.TempDir(), "clock_skew.so")
	output, err := exec.Command("cc", "-shared", "-fPIC", "-Wall", "-Werror",
		"-o", library, "testdata/clock_skew.c", "-ldl").CombinedOutput()
	check(t, err == nil, "build clock skew helper: %v\n%s", err, output)
	config := clusterConfig{env: []string{"LD_PRELOAD=" + library}}
	config.nodeEnv[0] = []string{"STREAM_CLOCK_OFFSET_MS=3600000"}
	config.nodeEnv[1] = []string{"STREAM_CLOCK_OFFSET_MS=-3600000"}
	group := newConfiguredCluster(t, false, config)

	leader := group.leader()
	client := group.streamClient(leader)
	body := []byte("lease clock")
	expectSequences(t, enqueue(t, client, ok, newID(), body), 1)

	// Leases must not expire early on a leader whose wall clock runs ahead or behind.
	first := take(t, client, ok, 1, 4096, 0)
	check(t, len(first) == 1, "expected one delivery, got %d", len(first))
	leased := time.Now()
	check(t, len(take(t, client, ok, 1, 4096, uint32(lease/2/time.Millisecond))) == 0,
		"lease expired before half of its duration")

	// Move leadership to a node with the opposite clock offset while the lease is held.
	group.stop(leader, true)
	next := group.leader()
	client = group.streamClient(next)
	redelivered := take(t, client, ok, 1, 4096, 5000)
	elapsed := time.Since(leased)
	check(t, len(redelivered) == 1, "lease was not redelivered after failover")
	expectDelivery(t, redelivered[0], 1, 2, body)
	check(t, elapsed >= lease-200*time.Millisecond && elapsed < lease+5*time.Second,
		"redelivered after %v, lease %v", elapsed, lease)
	ack(t, client, staleToken, first[0].token)
	ack(t, client, ok, redelivered[0].token)
}
