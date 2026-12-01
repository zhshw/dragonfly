// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	host     = "127.0.0.1"
	password = "test-password"
	lease    = 2200 * time.Millisecond
	replicas = 3
)

type node struct {
	raft, stream, nats string
	dir, log           string
	process            *os.Process
	done               chan struct{}
	err                error
}

type cluster struct {
	t      *testing.T
	binary string
	id     string
	queue  [16]byte
	nodes  [replicas]node
	config clusterConfig
}

type clusterConfig struct {
	initialBinary string
	args          []string
	env           []string
	nodeEnv       [replicas][]string
}

func require(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func check(t *testing.T, ok bool, format string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(format, args...)
	}
}

func newID() (id [16]byte) {
	rand.Read(id[:])
	return id
}

func reserveAddresses(t *testing.T, count int) []string {
	t.Helper()
	var addresses []string
	for range count {
		listener, err := net.Listen("tcp4", host+":0")
		require(t, err)
		defer listener.Close()
		addresses = append(addresses, listener.Addr().String())
	}
	return addresses
}

func newCluster(t *testing.T, withNATS bool) *cluster {
	t.Helper()
	return newConfiguredCluster(t, withNATS, clusterConfig{})
}

func newConfiguredCluster(t *testing.T, withNATS bool, config clusterConfig) *cluster {
	t.Helper()
	binary := os.Getenv("STREAMD_PATH")
	if binary == "" {
		binary = "../../../build-dbg/streamd"
	}
	binary, err := filepath.Abs(binary)
	require(t, err)
	storage := filepath.Join(filepath.Dir(binary), "raft_storage")
	for _, path := range []string{binary, storage} {
		_, err := os.Stat(path)
		require(t, err)
	}

	root := t.TempDir()
	id := newID()
	c := &cluster{t: t, binary: binary, id: base64.RawURLEncoding.EncodeToString(id[:]), queue: newID(), config: config}
	t.Cleanup(func() {
		c.stopAll(false)
		if t.Failed() {
			t.Log(c.logs())
		}
	})
	portCount := 2 * replicas
	if withNATS {
		portCount += replicas
	}
	addresses := reserveAddresses(t, portCount)
	for i := range c.nodes {
		n := &c.nodes[i]
		n.raft, n.stream = addresses[i], addresses[i+replicas]
		if withNATS {
			n.nats = addresses[i+2*replicas]
		}
		n.dir = filepath.Join(root, fmt.Sprint(i))
		n.log = n.dir + ".log"
		output, err := exec.Command(storage, "format", n.dir, c.id, fmt.Sprint(i)).CombinedOutput()
		check(t, err == nil, "format node %d: %v\n%s", i, err, output)
	}
	if config.initialBinary != "" {
		c.binary = config.initialBinary
	}
	c.startAll()
	c.binary = binary
	return c
}

func (c *cluster) start(i int) {
	c.t.Helper()
	n := &c.nodes[i]
	var raftVoters, streamVoters []string
	for voter := range c.nodes {
		peer := &c.nodes[voter]
		raftVoters = append(raftVoters, fmt.Sprintf("%d@%s", voter, peer.raft))
		streamVoters = append(streamVoters, fmt.Sprintf("%d@%s", voter, peer.stream))
	}
	args := []string{
		"--raft_cluster_id=" + c.id,
		fmt.Sprintf("--raft_node_id=%d", i), "--raft_quorum_voters=" + strings.Join(raftVoters, ","),
		"--raft_listen=" + n.raft, "--stream_listen=" + n.stream,
		"--stream_voters=" + strings.Join(streamVoters, ","),
		"--stream_queue_id=" + base64.RawURLEncoding.EncodeToString(c.queue[:]),
		fmt.Sprintf("--stream_lease_ms=%d", lease.Milliseconds()), "--stream_max_inflight=8",
		fmt.Sprintf("--stream_max_log_bytes=%d", 2<<20), "--proactor_threads=1",
		"--requirepass=" + password, "--dir=" + n.dir, "--logtostderr",
	}
	if n.nats != "" {
		var natsVoters []string
		for voter := range c.nodes {
			natsVoters = append(natsVoters, fmt.Sprintf("%d@%s", voter, c.nodes[voter].nats))
		}
		args = append(args, "--stream_nats_listen="+n.nats, "--stream_nats_voters="+strings.Join(natsVoters, ","))
	}
	log, err := os.OpenFile(n.log, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	require(c.t, err)
	defer log.Close()
	cmd := exec.Command(c.binary, append(args, c.config.args...)...)
	if len(c.config.env) != 0 || len(c.config.nodeEnv[i]) != 0 {
		cmd.Env = append(append(os.Environ(), c.config.env...), c.config.nodeEnv[i]...)
	}
	cmd.Stdout, cmd.Stderr = log, log
	require(c.t, cmd.Start())
	n.process, n.done = cmd.Process, make(chan struct{})
	go func() {
		n.err = cmd.Wait()
		close(n.done)
	}()
}

func waitUnbound(t *testing.T, addresses ...string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for _, address := range addresses {
		if address == "" {
			continue
		}
		for {
			listener, err := net.Listen("tcp4", address)
			if err == nil {
				listener.Close()
				break
			}
			if time.Now().After(deadline) {
				t.Errorf("address %s still bound after the node stopped: %v", address, err)
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func (c *cluster) startAll() {
	c.t.Helper()
	for i := range c.nodes {
		c.start(i)
	}
}

func (c *cluster) stop(i int, crash bool) {
	c.t.Helper()
	n := &c.nodes[i]
	if n.process == nil {
		return
	}
	var sig os.Signal = syscall.SIGTERM
	if crash {
		sig = os.Kill
	}
	if err := n.process.Signal(sig); err != nil && !errors.Is(err, os.ErrProcessDone) {
		c.t.Errorf("signal node %d: %v", i, err)
	}
	select {
	case <-n.done:
	case <-time.After(8 * time.Second):
		n.process.Kill()
		<-n.done
		c.t.Errorf("node %d did not stop", i)
	}
	n.process = nil

	// Wait() returns when the process exits. The kernel may still be tearing down its io_uring
	// instance, whose listening sockets stay bound until that work runs.
	waitUnbound(c.t, n.raft, n.stream, n.nats)
	if !crash && n.err != nil {
		c.t.Errorf("node %d: %v", i, n.err)
	}
}

func (c *cluster) stopAll(crash bool) {
	c.t.Helper()
	for i := range c.nodes {
		c.stop(i, crash)
	}
}

func (c *cluster) logs() string {
	var result strings.Builder
	for i := range c.nodes {
		n := &c.nodes[i]
		if data, err := os.ReadFile(n.log); err == nil {
			fmt.Fprintf(&result, "node %d\n%s\n", i, data[max(0, len(data)-4000):])
		}
	}
	return result.String()
}

func eventually(t *testing.T, limit time.Duration, description string, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}

func (c *cluster) leader() int {
	c.t.Helper()
	leader := -1
	eventually(c.t, 12*time.Second, "a ready Stream leader", func() bool {
		for i := range c.nodes {
			n := &c.nodes[i]
			if n.process == nil {
				continue
			}
			select {
			case <-n.done:
				c.t.Fatalf("node %d exited: %v", i, n.err)
			default:
			}
			client, err := dialStream(n.stream, c.queue, time.Second)
			if err != nil {
				continue
			}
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

func (c *cluster) streamClient(i int) *streamClient {
	c.t.Helper()
	client, err := dialStream(c.nodes[i].stream, c.queue, 7*time.Second)
	require(c.t, err)
	c.t.Cleanup(func() { client.Close() })
	return client
}
