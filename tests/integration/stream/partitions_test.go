// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"fmt"
	"testing"
	"time"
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
