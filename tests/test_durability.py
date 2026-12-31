#!/usr/bin/env python3
"""Crash-safety and Raft log regression tests.

Run all:   python3 tests/test_durability.py
Run one:   python3 tests/test_durability.py Durability.test_torn_tail

Nodes run in a temporary directory. Where a test needs a peer to misbehave, it
speaks the peer protocol itself instead of starting a full cluster.
"""
import os
import shutil
import socket
import struct
import subprocess
import tempfile
import threading
import time
import unittest

TERRADB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "terradb")
GET, PUT, DEL, LINGET, NOOP = range(5)


def read_exact(s, n):
    data = b""
    while len(data) < n:
        chunk = s.recv(n - len(data))
        if not chunk:
            raise EOFError
        data += chunk
    return data


def request(op, key, value=b"", node=0):
    with socket.create_connection(("127.0.0.1", 8080 + node), timeout=8) as s:
        s.sendall(struct.pack("<III", op, len(key), len(value)) + key + value)
        status, _, n = struct.unpack("<IiI", read_exact(s, 12))
        return status, read_exact(s, n)


def append_entries(node, term, leader, prev, prev_term, commit, entries=()):
    """entries: (index, term, key, value). Returns (term, match_index, success)."""
    msg = struct.pack("<II6Q", 1, 0, term, leader, prev, prev_term, commit, len(entries))
    for index, eterm, key, value in entries:
        msg += struct.pack("<5Q", index, eterm, PUT, len(key), len(value)) + key + value
    with socket.create_connection(("127.0.0.1", 9080 + node), timeout=5) as s:
        s.sendall(msg)
        read_exact(s, 8)
        return struct.unpack("<3Q", read_exact(s, 24))


def request_vote(node, term, candidate, last_index, last_term):
    with socket.create_connection(("127.0.0.1", 9080 + node), timeout=5) as s:
        s.sendall(struct.pack("<II4Q", 3, 32, term, candidate, last_index, last_term))
        read_exact(s, 8)
        return struct.unpack("<2Q", read_exact(s, 16))


class VotingPeer:
    """Grants every vote but never acknowledges AppendEntries."""

    def __init__(self, node):
        self.sock = socket.socket()
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 9080 + node))
        self.sock.listen(64)
        self.stopping = False
        self.thread = threading.Thread(target=self.loop, daemon=True)
        self.thread.start()

    def loop(self):
        while True:
            conn, _ = self.sock.accept()
            with conn:
                if self.stopping:
                    return
                try:
                    kind, _ = struct.unpack("<II", read_exact(conn, 8))
                    if kind == 3:
                        term = struct.unpack("<4Q", read_exact(conn, 32))[0]
                        conn.sendall(struct.pack("<IIQQ", 4, 16, term, 1))
                except (EOFError, OSError):
                    pass

    def close(self):
        self.stopping = True
        socket.create_connection(self.sock.getsockname()).close()  # wake accept()
        self.thread.join()
        self.sock.close()


class NodeTestCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.procs = []
        self.addCleanup(shutil.rmtree, self.dir)
        self.addCleanup(self.kill_all)

    # -- helpers --

    def path(self, name):
        return os.path.join(self.dir, "data", name)

    def log(self):
        with open(os.path.join(self.dir, "log")) as f:
            return f.read()

    def wait(self, cond, what, timeout=8):
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                if cond():
                    return
            except (OSError, EOFError):
                pass
            time.sleep(0.02)
        self.fail(f"timed out waiting for {what}\n{self.log()}")

    def spawn(self, node, total):
        with open(os.path.join(self.dir, "log"), "a") as out:
            p = subprocess.Popen([TERRADB, str(node), str(total)], cwd=self.dir,
                                 stdout=out, stderr=out)
        self.procs.append(p)
        return p

    def start(self, node=0, total=1):
        p = self.spawn(node, total)

        def up():
            for port in (8080 + node, 9080 + node):
                socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return True

        self.wait(up, "node to listen")
        return p

    def start_single(self):
        p = self.start()
        self.wait(lambda: request(LINGET, b"-")[1] == b"key not found", "leadership")
        return p

    def kill(self, p):
        p.kill()
        p.wait()

    def kill_all(self):
        for p in self.procs:
            self.kill(p)

    def assert_refuses_to_start(self, message):
        p = self.spawn(0, 1)
        self.assertEqual(p.wait(timeout=5), 1)
        self.assertIn(message, self.log())

    def put(self, key, value):
        self.assertEqual(request(PUT, key, value), (0, b""))


class Durability(NodeTestCase):
    # -- WAL recovery --

    def test_survives_kill(self):
        p = self.start_single()
        self.put(b"a", b"1")
        self.put(b"b", b"2")
        self.assertEqual(request(DEL, b"a")[0], 0)
        self.kill(p)
        self.start_single()
        self.assertEqual(request(LINGET, b"a")[0], 1)
        self.assertEqual(request(LINGET, b"b"), (0, b"2"))

    def test_torn_tail(self):
        p = self.start_single()
        self.put(b"a", b"1")
        self.kill(p)
        with open(self.path("node_0.wal"), "rb") as f:
            record = f.read()[8:]  # skip the file magic
        # Records cut short, plus space that was allocated but never written.
        for n, tail in enumerate((record[:1], record[:39], b"\0" * 100)):
            with self.subTest(tail=len(tail)):
                with open(self.path("node_0.wal"), "ab") as f:
                    f.write(tail)
                key = b"after%d" % n
                p = self.start_single()
                self.put(key, b"kept")
                self.kill(p)
                p = self.start_single()
                self.assertEqual(request(GET, b"a"), (0, b"1"))
                self.assertEqual(request(GET, key), (0, b"kept"))
                self.kill(p)

    def test_damage_before_tail_is_not_dropped_silently(self):
        p = self.start_single()
        self.put(b"first", b"AAAAAAAA")
        self.put(b"second", b"BBBBBBBB")
        self.kill(p)
        with open(self.path("node_0.wal"), "r+b") as f:
            f.seek(f.read().index(b"AAAAAAAA"))
            f.write(b"X")
        self.assert_refuses_to_start("checksum mismatch")

    def test_upgrades_old_format(self):
        os.mkdir(self.path(""))
        old = b""
        for i, (op, key, value) in enumerate(((PUT, b"a", b"1"), (PUT, b"b", b"2"),
                                              (77, b"junk", b""), (DEL, b"a", b"")), 1):
            old += struct.pack("<QQIIII", i, 3, op, len(key), len(value), 0) + key + value
        torn = old + b"\x05\0\0"
        with open(self.path("node_0.wal"), "wb") as f:
            f.write(torn)
        with open(self.path("raft_0.state"), "wb") as f:
            f.write(struct.pack("<Qii", 3, 0, 0))
        for _ in range(2):  # upgrade, then reopen the upgraded file
            p = self.start_single()
            self.assertEqual(request(GET, b"a")[0], 1)
            self.assertEqual(request(GET, b"b"), (0, b"2"))
            self.kill(p)
        with open(self.path("node_0.wal.v1.bak"), "rb") as f:
            self.assertEqual(f.read(), torn)

    # -- term and vote --

    def test_vote_survives_kill(self):
        p = self.start(0, 3)
        self.assertEqual(request_vote(0, 1000, 1, 0, 0), (1000, 1))
        self.kill(p)
        self.start(0, 3)
        self.assertEqual(request_vote(0, 1000, 2, 0, 0)[1], 0)

    def test_damaged_vote_file(self):
        p = self.start_single()
        self.kill(p)
        os.truncate(self.path("raft_0.state"), 0)
        self.assert_refuses_to_start("is damaged")
        os.remove(self.path("raft_0.state"))
        self.assert_refuses_to_start("is missing")

    # -- follower log --

    def test_acknowledged_entries_are_on_disk(self):
        p = self.start(0, 3)
        entries = [(i, 1000, b"k%d" % i, b"v") for i in (1, 2, 3)]
        self.assertEqual(append_entries(0, 1000, 1, 0, 0, 0, entries), (1000, 3, 1))
        self.kill(p)
        self.start(0, 3)
        # Still uncommitted, so not visible, but still in the log.
        self.assertEqual(request(GET, b"k3")[0], 1)
        self.assertEqual(append_entries(0, 5000, 1, 3, 1000, 3), (5000, 3, 1))
        self.assertEqual(request(GET, b"k3"), (0, b"v"))

    def test_only_verified_entries_are_acknowledged(self):
        self.start(0, 3)
        entries = [(i, 1000, b"k%d" % i, b"old") for i in (1, 2, 3)]
        append_entries(0, 1000, 1, 0, 0, 0, entries)
        # A new leader matched index 1 only; 2 and 3 are leftovers. Even with a
        # higher leader_commit they must be neither acknowledged nor applied.
        self.assertEqual(append_entries(0, 5000, 2, 1, 1000, 3), (5000, 1, 1))
        self.assertEqual(request(GET, b"k1"), (0, b"old"))
        self.assertEqual(request(GET, b"k2")[0], 1)

    def test_conflicting_suffix_stays_replaced(self):
        p = self.start(0, 3)
        old = [(i, 1000, b"k%d" % i, b"old") for i in (1, 2, 3)]
        append_entries(0, 1000, 1, 0, 0, 1, old)
        self.assertEqual(append_entries(0, 5000, 2, 1, 1000, 2, [(2, 5000, b"new", b"v")]),
                         (5000, 2, 1))
        self.kill(p)
        self.start(0, 3)
        self.assertEqual(request(GET, b"k1"), (0, b"old"))
        self.assertEqual(request(GET, b"new"), (0, b"v"))
        # Index 3 is gone, so a leader claiming it is there must be refused.
        self.assertEqual(append_entries(0, 9000, 1, 3, 1000, 2)[1:], (2, 0))

    # -- leader --

    def test_overwritten_write_is_not_reported_ok(self):
        for node in (1, 2):
            peer = VotingPeer(node)
            self.addCleanup(peer.close)
        self.start(0, 3)
        self.wait(lambda: "became leader" in self.log(), "leadership")
        result = []
        t = threading.Thread(target=lambda: result.append(request(PUT, b"x", b"mine")))
        t.start()
        time.sleep(0.5)  # let the write reach the log; index 1 is the no-op
        self.assertEqual(result, [])
        append_entries(0, 5000, 1, 0, 0, 2, [(1, 5000, b"y", b"1"), (2, 5000, b"z", b"2")])
        t.join()
        self.assertEqual(result[0][0], 1)
        self.assertIn(b"leadership lost", result[0][1])
        self.assertEqual(request(GET, b"x")[0], 1)
        self.assertEqual(request(GET, b"z"), (0, b"2"))

    def test_cluster_survives_killing_every_node(self):
        nodes = [self.start(i, 3) for i in range(3)]

        def write(key, value):
            return any(request(PUT, key, value, n)[0] == 0 for n in range(3))

        self.wait(lambda: write(b"k0", b"0"), "leader")
        for i in range(1, 30):
            self.wait(lambda: write(b"k%d" % i, b"%d" % i), "write")
        for p in nodes:
            p.kill()
        for p in nodes:
            p.wait()
        for i in range(3):
            self.start(i, 3)
        # The new leader must serve old data without needing a new write first.
        for i in range(30):
            self.wait(lambda: request(LINGET, b"k%d" % i) == (0, b"%d" % i), "k%d" % i)

    def test_unknown_operation_is_rejected(self):
        self.start_single()
        for op in (NOOP, 77):
            self.assertEqual(request(op, b"k"), (1, b"unknown operation"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
