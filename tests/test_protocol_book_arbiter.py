import random
import unittest

from feedguard.arbiter import Arbiter
from feedguard.book import Book, BookIntegrityError
from feedguard.protocol import (
    Add, Delete, Execute, Modify, ProtocolError, decode_packet, encode_message, encode_packet,
)


class ProtocolTest(unittest.TestCase):
    def test_roundtrip(self):
        msgs = [Add(1, 7, "B", 10050, 100), Modify(1, 10040, 80), Execute(1, 30, 9), Delete(1)]
        pkt = decode_packet(encode_packet(42, [encode_message(m) for m in msgs], 123456789, channel=3))
        self.assertEqual((pkt.seq, pkt.send_ts, pkt.channel), (42, 123456789, 3))
        self.assertEqual(pkt.msgs, msgs)

    def test_heartbeat(self):
        pkt = decode_packet(encode_packet(99, [], 1))
        self.assertTrue(pkt.is_heartbeat)
        self.assertEqual(pkt.seq, 99)

    def test_rejects_garbage(self):
        good = encode_packet(1, [encode_message(Add(1, 1, "S", 5, 5))], 0)
        for bad in (b"", b"\x00" * 24, good[:-1], good + b"x", b"\x46\x47\x02" + good[3:]):
            with self.assertRaises(ProtocolError):
                decode_packet(bad)

    def test_fuzz_never_crashes_unexpectedly(self):
        rnd = random.Random(1)
        good = encode_packet(1, [encode_message(Add(1, 1, "S", 5, 5))] * 3, 0)
        for _ in range(3000):
            b = bytearray(good)
            for _ in range(rnd.randint(1, 4)):
                b[rnd.randrange(len(b))] = rnd.randrange(256)
            try:
                decode_packet(bytes(b[: rnd.randint(0, len(b))]))
            except ProtocolError:
                pass


class BookTest(unittest.TestCase):
    def test_levels_and_digest(self):
        b = Book()
        b.apply(Add(1, 1, "B", 100, 10))
        b.apply(Add(2, 1, "B", 100, 5))
        b.apply(Add(3, 1, "S", 101, 7))
        self.assertEqual(b.bbo(1), ((100, 15), (101, 7)))
        b.apply(Execute(1, 4, 1))
        b.apply(Modify(2, 99, 5))
        self.assertEqual(b.bbo(1), ((100, 6), (101, 7)))
        b.apply(Delete(3))
        self.assertEqual(b.bbo(1)[1], None)
        b2 = Book()
        b2.reset(b.snapshot())
        self.assertEqual(b.digest(), b2.digest())

    def test_integrity_errors(self):
        b = Book()
        with self.assertRaises(BookIntegrityError):
            b.apply(Delete(5))
        b.apply(Add(1, 1, "B", 1, 1))
        with self.assertRaises(BookIntegrityError):
            b.apply(Execute(1, 2, 1))


class ArbiterTest(unittest.TestCase):
    def seqs(self, out):
        return [s for s, _ in out]

    def test_dedup_and_line_race(self):
        a = Arbiter()
        self.assertEqual(self.seqs(a.on_packet("A", 1, ["m1", "m2"], 0.0)), [1, 2])
        self.assertEqual(a.on_packet("B", 1, ["m1", "m2"], 0.0), [])
        self.assertEqual(self.seqs(a.on_packet("B", 3, ["m3"], 0.0)), [3])
        self.assertEqual(a.stats.first_by_line, {"A": 2, "B": 1})
        self.assertEqual(a.stats.dups_by_line, {"B": 2})
        self.assertFalse(a.in_gap)

    def test_gap_healed_by_other_line(self):
        a = Arbiter(gap_timeout=0.01)
        a.on_packet("A", 1, ["1"], 0.0)
        a.on_packet("A", 3, ["3"], 0.0)  # 2 lost on A
        self.assertTrue(a.in_gap)
        self.assertEqual(a.due_requests(0.005), [])  # still inside the grace period
        self.assertEqual(self.seqs(a.on_packet("B", 2, ["2"], 0.006)), [2, 3])
        self.assertEqual(a.stats.gaps_healed_by_other_line, 1)
        self.assertEqual(a.stats.retransmit_requests, 0)

    def test_gap_recovered_by_retransmit(self):
        a = Arbiter(gap_timeout=0.01)
        a.on_packet("A", 1, ["1"], 0.0)
        a.on_packet("A", 5, ["5"], 0.0)
        self.assertEqual(a.due_requests(0.02), [("R", 2, 3)])
        self.assertEqual(a.due_requests(0.03), [])  # waits retry_timeout before asking again
        self.assertEqual(self.seqs(a.on_retransmit(2, ["2", "3", "4"], 0.04)), [2, 3, 4, 5])
        self.assertEqual(a.stats.gaps_recovered, 1)
        self.assertAlmostEqual(a.stats.recovery_seconds[0], 0.04)

    def test_tail_gap_from_heartbeat(self):
        a = Arbiter(gap_timeout=0.0)
        a.on_packet("A", 1, ["1"], 0.0)
        a.on_heartbeat("A", 4, 0.0)  # publisher already sent 2 and 3
        self.assertEqual(a.due_requests(0.001), [("R", 2, 2)])

    def test_retries_then_snapshot(self):
        a = Arbiter(gap_timeout=0.0, retry_timeout=0.1, max_retries=2)
        a.on_packet("A", 3, ["3"], 0.0)
        self.assertEqual(a.due_requests(0.0), [("R", 1, 2)])
        self.assertEqual(a.due_requests(0.1), [("R", 1, 2)])
        self.assertEqual(a.due_requests(0.2), [("S",)])
        out = a.on_snapshot(10, 0.3)
        self.assertEqual(out, [])
        self.assertEqual(a.next_seq, 11)
        self.assertEqual(self.seqs(a.on_packet("A", 11, ["11"], 0.3)), [11])

    def test_too_old_escalates_to_snapshot(self):
        a = Arbiter(gap_timeout=0.0)
        a.on_packet("A", 100, ["100"], 0.0)
        a.due_requests(0.0)
        a.on_too_old(50, 0.01)
        self.assertEqual(a.due_requests(0.01), [("S",)])

    def test_large_gap_requested_in_chunks(self):
        a = Arbiter(gap_timeout=0.0, max_request=10)
        a.on_packet("A", 26, ["x"], 0.0)
        self.assertEqual(a.due_requests(0.0), [("R", 1, 10)])
        a.on_retransmit(1, list(range(10)), 0.01)
        self.assertEqual(a.due_requests(0.01), [("R", 11, 10)])

    def test_random_loss_delivers_everything_in_order(self):
        rnd = random.Random(7)
        a = Arbiter(gap_timeout=0.0, retry_timeout=0.0)
        n, delivered, now = 5000, [], 0.0
        for s in range(1, n + 1):
            now += 0.001
            for line in ("A", "B"):
                if rnd.random() > 0.2:
                    delivered += a.on_packet(line, s, [s], now)
            for req in a.due_requests(now):
                if req[0] == "R":
                    _, start, cnt = req
                    delivered += a.on_retransmit(start, list(range(start, start + cnt)), now)
        a.on_heartbeat("A", n + 1, now)
        for req in a.due_requests(now + 1):
            delivered += a.on_retransmit(req[1], list(range(req[1], req[1] + req[2])), now + 1)
        self.assertEqual([m for _, m in delivered], list(range(1, n + 1)))
        self.assertGreater(a.stats.gaps_recovered, 0)


if __name__ == "__main__":
    unittest.main()
