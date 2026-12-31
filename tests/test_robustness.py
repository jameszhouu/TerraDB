#!/usr/bin/env python3
"""Tests that bad input, unresponsive peers and taken ports cannot crash or hang a node.

Run all:   python3 tests/test_robustness.py
"""
import os
import resource
import signal
import socket
import struct
import time
import unittest

from test_durability import (GET, LINGET, PUT, NodeTestCase,
                             append_entries, read_exact, request)

HUGE = 2**64 - 1


class Robustness(NodeTestCase):
    def cluster(self):
        """Start 3 nodes. Returns (processes, leader id)."""
        nodes = [self.start(i, 3) for i in range(3)]
        leader = []

        def elected():
            for n in range(3):
                if request(PUT, b"probe", b"1", n)[0] == 0:
                    leader.append(n)
                    return True
            return False

        self.wait(elected, "leader")
        return nodes, leader[0]

    def freeze(self, p):
        """Stop a process. The kernel still accepts connections for it."""
        p.send_signal(signal.SIGSTOP)

    def timed(self, *args):
        began = time.time()
        return request(*args), time.time() - began

    # -- malformed input --

    def test_oversized_client_request(self):
        p = self.start_single()
        # Lengths that lie: the data never comes.
        for sizes in ((0xFFFFFFFF, 0), (0, 0xFFFFFFFF), (0xFFFFFFFF, 0xFFFFFFFF)):
            with socket.create_connection(("127.0.0.1", 8080)) as s:
                s.sendall(struct.pack("<III", PUT, *sizes))
        # Honest but too large: refused, and the connection stays usable.
        with socket.create_connection(("127.0.0.1", 8080), timeout=8) as s:
            key = b"k" * (2 << 20)
            s.sendall(struct.pack("<III", PUT, len(key), 0) + key)
            status, _, n = struct.unpack("<IiI", read_exact(s, 12))
            self.assertEqual((status, read_exact(s, n)), (1, b"key or value too large"))
            s.sendall(struct.pack("<III", PUT, 1, 1) + b"kv")
            self.assertEqual(struct.unpack("<IiI", read_exact(s, 12))[0], 0)
        self.assertIsNone(p.poll())

    def test_large_value_is_accepted(self):
        _, leader = self.cluster()
        value = b"v" * (16 << 20)  # the limit
        self.assertEqual(request(PUT, b"big", value, leader)[0], 0)
        for n in range(3):
            self.wait(lambda: request(GET, b"big", b"", n) == (0, value), "replication")

    def test_malformed_peer_requests(self):
        p = self.start(0, 3)
        self.assertEqual(append_entries(0, 1000, 1, 0, 0, 1, [(1, 1000, b"k", b"v")])[2], 1)

        def raw(kind, body):
            with socket.create_connection(("127.0.0.1", 9080), timeout=5) as s:
                s.sendall(struct.pack("<II", kind, 0) + body)
                try:
                    self.assertEqual(s.recv(1), b"")
                except ConnectionResetError:
                    pass

        entry = struct.pack("<5Q", 2, 1000, PUT, HUGE, 0)
        raw(99, b"")                                                    # unknown RPC
        raw(1, struct.pack("<6Q", 1000, 1, 1, 1000, 1, HUGE) + entry)   # huge key
        raw(1, struct.pack("<6Q", HUGE, 1, 1, 1000, 1, 0))              # huge term
        raw(1, struct.pack("<6Q", 1000, 7, 1, 1000, 1, 0))              # unknown leader
        raw(3, struct.pack("<4Q", HUGE, 1, 1, 1000))
        raw(3, struct.pack("<4Q", 1000, HUGE, 1, 1000))                 # unknown candidate
        raw(5, struct.pack("<Q", HUGE))
        # A huge count followed by nothing.
        with socket.create_connection(("127.0.0.1", 9080)) as s:
            s.sendall(struct.pack("<II6Q", 1, 0, 1000, 1, 1, 1000, 1, 1 << 62))

        # Well formed, but impossible from a correct leader. All must be refused.
        for prev, prev_term, entries in (
                (0, 0, [(1, 5000, b"k", b"other")]),    # replaces a committed entry
                (1, 999, []),                           # contradicts a committed entry
                (1, 1000, [(0, 1000, b"x", b"")]),      # index out of sequence
                (1, 1000, [(2, 9000, b"x", b"")]),      # entry newer than its leader
                (1, 1000, [(2, 1, b"x", b"")]),         # terms going backwards
                (HUGE, 1000, [])):
            with self.subTest(prev=prev, entries=entries):
                self.assertEqual(append_entries(0, 5000, 1, prev, prev_term, 1, entries)[2], 0)
        self.assertIsNone(p.poll())
        self.assertEqual(request(GET, b"k"), (0, b"v"))
        self.kill(p)
        self.start(0, 3)  # and nothing harmful was saved
        self.assertEqual(request(GET, b"k"), (0, b"v"))

    def test_running_out_of_descriptors(self):
        p = self.start_single()
        resource.prlimit(p.pid, resource.RLIMIT_NOFILE, (40, 40))
        conns = [socket.create_connection(("127.0.0.1", 8080)) for _ in range(80)]
        time.sleep(0.3)
        for c in conns:
            c.close()
        self.wait(lambda: request(PUT, b"a", b"1")[0] == 0, "recovery")
        self.assertIsNone(p.poll())

    # -- unresponsive peers --

    def test_one_frozen_follower(self):
        nodes, leader = self.cluster()
        frozen, healthy = [n for n in range(3) if n != leader]
        self.freeze(nodes[frozen])
        for i in range(200):
            result, took = self.timed(PUT, b"k", b"%d" % i, leader)
            self.assertEqual(result[0], 0)
            self.assertLess(took, 1)
            for n in (leader, healthy):
                result, took = self.timed(LINGET, b"k", b"", n)
                self.assertEqual(result, (0, b"%d" % i))
                self.assertLess(took, 1)
        if os.path.isdir("/proc"):
            self.assertLess(len(os.listdir(f"/proc/{nodes[leader].pid}/task")), 20)
        # It catches up once it responds again.
        nodes[frozen].send_signal(signal.SIGCONT)
        self.wait(lambda: request(GET, b"k", b"", frozen) == (0, b"199"), "catch-up")

    def test_read_fails_promptly_without_a_quorum(self):
        nodes, leader = self.cluster()
        for n in range(3):
            if n != leader:
                self.freeze(nodes[n])
        result, took = self.timed(LINGET, b"probe", b"", leader)
        self.assertEqual(result[0], 1)
        self.assertLess(took, 3)

    def test_failover_with_a_frozen_leader(self):
        nodes, leader = self.cluster()
        self.assertEqual(request(PUT, b"k", b"1", leader)[0], 0)
        self.freeze(nodes[leader])
        others = [n for n in range(3) if n != leader]
        self.wait(lambda: any(request(PUT, b"k", b"2", n)[0] == 0 for n in others), "failover")
        for n in others:
            self.assertEqual(request(LINGET, b"k", b"", n), (0, b"2"))
        # The old leader must not serve its outdated value when it wakes up.
        nodes[leader].send_signal(signal.SIGCONT)
        for _ in range(50):
            self.assertNotEqual(request(LINGET, b"k", b"", leader), (0, b"1"))

    def test_catch_up_across_batches(self):
        nodes, leader = self.cluster()
        behind = (leader + 1) % 3
        self.kill(nodes[behind])
        with socket.create_connection(("127.0.0.1", 8080 + leader), timeout=8) as s:
            for i in range(2500):
                key = b"k%d" % i
                s.sendall(struct.pack("<III", PUT, len(key), 1) + key + b"v")
                self.assertEqual(struct.unpack("<IiI", read_exact(s, 12))[0], 0)
        self.start(behind, 3)
        self.wait(lambda: request(GET, b"k2499", b"", behind) == (0, b"v"), "catch-up")
        self.assertEqual(request(GET, b"k0", b"", behind), (0, b"v"))

    # -- ports --

    def test_port_in_use(self):
        for port in (8080, 9080):
            with self.subTest(port=port), socket.socket() as s:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                s.bind(("0.0.0.0", port))
                s.listen()
                self.assert_refuses_to_start(f"cannot listen on port {port}")
                self.assertFalse(os.path.exists(self.path("node_0.wal")))

    def test_second_copy_leaves_the_running_node_alone(self):
        self.start_single()
        self.put(b"a", b"1")
        self.assert_refuses_to_start("cannot listen on port")
        self.put(b"b", b"2")
        self.kill_all()
        self.start_single()
        self.assertEqual(request(GET, b"a"), (0, b"1"))
        self.assertEqual(request(GET, b"b"), (0, b"2"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
