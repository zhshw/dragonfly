import base64
from contextlib import ExitStack
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import time
import unittest
import uuid


HOST = "127.0.0.1"
MAX_FRAME = 4 << 20
HELLO, AUTH, INFO, ENQUEUE, TAKE, ACK = range(1, 7)
OK, NOT_LEADER, QUEUE_FULL, STALE_TOKEN, RESPONSE_TOO_SMALL = 0, 6, 8, 11, 14


def encoded_id(value):
    return base64.urlsafe_b64encode(value).decode().rstrip("=")


def blob(value):
    return struct.pack(">I", len(value)) + value


def frame(op, correlation, payload):
    return struct.pack(">IHHQ", len(payload) + 12, op, 0, correlation) + payload


class Client:
    def __init__(self, port, queue):
        self.resource = queue + struct.pack(">I", 0)
        self.socket = socket.create_connection((HOST, port), timeout=7)
        self.next_id = 1
        try:
            hello = b"DFLYSTRM" + frame(HELLO, self.next_id, struct.pack(">HHI", 1, 1, MAX_FRAME))
            # Force the preface, length and payload to cross socket reads.
            for part in (hello[:3], hello[3:9], hello[9:17], hello[17:]):
                self.socket.sendall(part)
            code, fields = self.receive(HELLO, self.next_id)
            assert code == OK and struct.unpack(">HIHI", fields) == (1, MAX_FRAME, 4, 5000)
            self.next_id += 1
            assert self.call(AUTH, b"\x00\x06stream" + blob(b"test-password")) == (OK, b"")
        except Exception:
            self.socket.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.socket.close()

    def read(self, size):
        result = bytearray()
        while len(result) < size:
            data = self.socket.recv(size - len(result))
            if not data:
                raise EOFError("Stream response interrupted")
            result.extend(data)
        return bytes(result)

    def send(self, op, payload):
        correlation = self.next_id
        self.next_id += 1
        self.socket.sendall(frame(op, correlation, payload))
        return correlation

    def receive(self, op, correlation):
        received_op, received_id, code, data = self.receive_any()
        assert (received_op, received_id) == (op, correlation)
        return code, data

    def receive_any(self):
        size, received_op, flags, received_id = struct.unpack(">IHHQ", self.read(16))
        assert flags == 1
        payload = self.read(size - 12)
        return received_op, received_id, struct.unpack_from(">H", payload)[0], payload[2:]

    def call(self, op, payload):
        return self.receive(op, self.send(op, payload))

    def info(self):
        code, data = self.call(INFO, self.resource)
        assert code == OK
        term, role, ready, host_len = struct.unpack_from(">IBBH", data, 20)
        host = data[28 : 28 + host_len].decode()
        port, _, _, _, ready_count, leased_count, size = struct.unpack_from(
            ">HIQQQQQ", data, 28 + host_len
        )
        return term, role, ready, host, port, ready_count, leased_count, size

    def enqueue_payload(self, request_id, messages):
        return (
            self.resource
            + request_id
            + struct.pack(">H", len(messages))
            + b"".join(map(blob, messages))
        )

    def enqueue(self, request_id, messages):
        code, data = self.call(ENQUEUE, self.enqueue_payload(request_id, messages))
        if code != OK:
            return code, data
        count = struct.unpack_from(">H", data)[0]
        return code, list(struct.unpack_from(f">{count}Q", data, 2))

    def take(self, count=1, wait_ms=0, limit=MAX_FRAME - 12):
        code, data = self.call(TAKE, self.resource + struct.pack(">HII", count, limit, wait_ms))
        if code != OK:
            return code, data
        count = struct.unpack_from(">H", data)[0]
        offset = 2
        result = []
        for _ in range(count):
            seq, token, attempt, expires, length = struct.unpack_from(">Q16sIQI", data, offset)
            offset += 40
            result.append((seq, token, attempt, expires, data[offset : offset + length]))
            offset += length
        assert offset == len(data)
        return code, result

    def ack(self, *tokens):
        code, data = self.call(
            ACK, self.resource + struct.pack(">H", len(tokens)) + b"".join(tokens)
        )
        assert code == OK
        return list(struct.unpack(f">{len(tokens) + 1}H", data)[1:])


class StreamQueueTest(unittest.TestCase):
    def setUp(self):
        self.binary = Path(os.environ.get("DRAGONFLY_PATH", "build-dbg/dragonfly")).resolve()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.procs = {}
        self.addCleanup(self.stop_nodes)
        self.cluster = encoded_id(uuid.uuid4().bytes)
        self.queue = uuid.uuid4().bytes
        with ExitStack() as reserved:
            sockets = [reserved.enter_context(socket.socket()) for _ in range(6)]
            for s in sockets:
                s.bind((HOST, 0))
            self.raft = [s.getsockname()[1] for s in sockets[:3]]
            self.stream = [s.getsockname()[1] for s in sockets[3:]]
        for i in range(3):
            subprocess.run(
                [
                    self.binary.with_name("raft_storage"),
                    "format",
                    self.root / str(i),
                    self.cluster,
                    str(i),
                ],
                check=True,
                stdout=subprocess.DEVNULL,
            )
            self.start(i)

    def start(self, node):
        raft_voters = ",".join(f"{i}@{HOST}:{port}" for i, port in enumerate(self.raft))
        stream_voters = ",".join(f"{i}@{HOST}:{port}" for i, port in enumerate(self.stream))
        with (self.root / f"{node}.log").open("ab") as log:
            self.procs[node] = subprocess.Popen(
                [
                    self.binary,
                    "--cluster_mode=raft",
                    "--raft_role=queue",
                    f"--raft_cluster_id={self.cluster}",
                    f"--raft_node_id={node}",
                    f"--raft_quorum_voters={raft_voters}",
                    f"--raft_listen={HOST}:{self.raft[node]}",
                    f"--stream_listen={HOST}:{self.stream[node]}",
                    f"--stream_voters={stream_voters}",
                    f"--stream_queue_id={encoded_id(self.queue)}",
                    "--stream_lease_ms=2200",
                    "--stream_max_inflight=8",
                    f"--stream_max_log_bytes={2 << 20}",
                    "--port=0",
                    "--proactor_threads=1",
                    "--requirepass=test-password",
                    f"--dir={self.root / str(node)}",
                    "--logtostderr",
                ],
                stdout=log,
                stderr=log,
            )

    def stop(self, node, crash=False):
        proc = self.procs.pop(node)
        if proc.poll() is None:
            proc.kill() if crash else proc.terminate()
            try:
                proc.wait(8)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                self.fail("Stream node did not stop")
        if not crash:
            self.assertEqual(proc.returncode, 0, self.logs())

    def stop_nodes(self):
        for node in list(self.procs):
            self.stop(node)

    def logs(self):
        return "\n".join(
            f"node {i}\n{(self.root / f'{i}.log').read_text(errors='replace')[-4000:]}"
            for i in range(3)
        )

    def client(self, node):
        return Client(self.stream[node], self.queue)

    def leader(self, timeout=12):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for node, proc in self.procs.items():
                self.assertIsNone(proc.poll(), self.logs())
                try:
                    with self.client(node) as client:
                        if client.info()[1:3] == (2, 1):
                            return node
                except (OSError, EOFError):
                    continue
            time.sleep(0.04)
        self.fail("Stream queue leader did not become ready\n" + self.logs())

    def test_three_replicas_failover_leases_restart_and_minority(self):
        leader = self.leader()
        with self.client(leader) as client:
            first, second = client.next_id, client.next_id + 1
            client.socket.sendall(
                frame(INFO, first, client.resource) + frame(INFO, second, client.resource)
            )
            self.assertEqual(
                {client.receive_any()[:3] for _ in range(2)},
                {(INFO, first, OK), (INFO, second, OK)},
            )
        follower = next(node for node in self.procs if node != leader)
        with self.client(follower) as client:
            deadline = time.monotonic() + 5
            while client.info()[4] != self.stream[leader]:
                self.assertLess(time.monotonic(), deadline, self.logs())
                time.sleep(0.02)
            code, reply = client.enqueue(uuid.uuid4().bytes, [b"redirect"])
            self.assertEqual(code, NOT_LEADER)
            size = struct.unpack_from(">H", reply)[0]
            _, host_size = struct.unpack_from(">IH", reply, size + 2)
            self.assertEqual(reply[size + 8 : size + 8 + host_size], HOST.encode())
            self.assertEqual(
                struct.unpack_from(">H", reply, size + 8 + host_size)[0], self.stream[leader]
            )

        request_id = uuid.uuid4().bytes
        payloads = [b"\0\xff\r\n", b"second"]
        with self.client(leader) as disconnected, self.client(leader) as observer:
            disconnected.send(ENQUEUE, disconnected.enqueue_payload(request_id, payloads))
            deadline = time.monotonic() + 5
            while observer.info()[5] != 2:
                self.assertLess(time.monotonic(), deadline, self.logs())
                time.sleep(0.02)
        self.stop(leader, crash=True)

        new_leader = self.leader()
        self.assertNotEqual(new_leader, leader)
        with self.client(new_leader) as client:
            self.assertEqual(client.enqueue(request_id, payloads), (OK, [1, 2]))
            self.assertEqual(client.enqueue(request_id, [b"different"])[0], 10)
            self.assertEqual(client.take(limit=4)[0], RESPONSE_TOO_SMALL)
            code, results = client.take(count=2)
            self.assertEqual(code, OK)
            self.assertEqual(
                [(row[0], row[2], row[4]) for row in results],
                [(1, 1, payloads[0]), (2, 1, payloads[1])],
            )
            self.assertEqual(client.ack(results[1][1], results[1][1]), [OK, OK])
            self.assertEqual(client.ack(results[1][1]), [OK])
            code, retried = client.take(wait_ms=4500)
            self.assertEqual(code, OK)
            self.assertEqual([(row[0], row[2], row[4]) for row in retried], [(1, 2, payloads[0])])
            self.assertEqual(client.ack(results[0][1]), [STALE_TOKEN])
            self.assertEqual(client.ack(retried[0][1]), [OK])
            self.assertEqual(client.enqueue(uuid.uuid4().bytes, [b"after restart"]), (OK, [3]))

        for node in list(self.procs):
            self.stop(node, crash=True)
        for node in range(3):
            self.start(node)
        leader = self.leader()
        with self.client(leader) as client:
            self.assertEqual(client.enqueue(request_id, payloads), (OK, [1, 2]))
            self.assertEqual(client.ack(results[1][1]), [OK])
            code, remaining = client.take(count=4)
            self.assertEqual(code, OK)
            self.assertEqual([(row[0], row[4]) for row in remaining], [(3, b"after restart")])
            self.assertEqual(client.ack(remaining[0][1]), [OK])
            self.assertEqual(client.take(wait_ms=100), (OK, []))

            big = b"\xa5" * (1 << 20)
            self.assertEqual(client.enqueue(uuid.uuid4().bytes, [big]), (OK, [4]))
            self.assertEqual(client.enqueue(uuid.uuid4().bytes, [big])[0], QUEUE_FULL)
            code, remaining = client.take()
            self.assertEqual(code, OK)
            self.assertEqual(remaining[0][4], big)
            self.assertEqual(client.ack(remaining[0][1]), [OK])

        for node in list(self.procs):
            if node != leader:
                self.stop(node, crash=True)
        with self.client(leader) as client:
            code, _ = client.enqueue(uuid.uuid4().bytes, [b"minority"])
            self.assertIn(code, (NOT_LEADER, 7, 9))
        self.assertIn("Stream client I/O: Folly AsyncIoUringSocket", self.logs())


if __name__ == "__main__":
    unittest.main()
