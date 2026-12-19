import unittest

from feedguard import fix as f
from feedguard.session import Session


def wire(src: Session, dst: Session, now: float, drop: bool = False) -> list:
    """Moves src's outbox to dst through the real codec; returns delivered app messages."""
    raw = src.take_outbox()
    if drop or not raw:
        return []
    out = []
    for m in f.FixParser().feed(raw):
        out += dst.on_message(m, now)
    return out


class CodecTest(unittest.TestCase):
    def test_roundtrip_and_checksum(self):
        raw = f.encode(f.NEW_ORDER, "CLIENT", "GW", 7, [(f.CL_ORD_ID, "o1"), (f.PRICE, "100.25")])
        (m,) = f.FixParser().feed(raw)
        self.assertEqual((m.type, m.seq, m.get(f.CL_ORD_ID), m.get(f.PRICE)), ("D", 7, "o1", "100.25"))
        self.assertTrue(raw.endswith(f"10={sum(raw[:-7]) % 256:03d}\x01".encode()))

    def test_stream_split_anywhere(self):
        raws = b"".join(f.encode(f.HEARTBEAT, "A", "B", i) for i in range(1, 6))
        p, got = f.FixParser(), []
        for i in range(len(raws)):
            got += p.feed(raws[i:i + 1])
        self.assertEqual([m.seq for m in got], [1, 2, 3, 4, 5])

    def test_bad_checksum(self):
        raw = bytearray(f.encode(f.HEARTBEAT, "A", "B", 1))
        raw[-3] = ord("0") if raw[-3] != ord("0") else ord("1")
        with self.assertRaises(f.FixError):
            f.FixParser().feed(bytes(raw))


class SessionTest(unittest.TestCase):
    def setUp(self):
        self.c = Session("CLIENT", "GW", heartbeat=1.0, initiator=True)
        self.g = Session("GW", "CLIENT", heartbeat=1.0, initiator=False)
        for s in (self.c, self.g):
            s.connected(0.0)
        self.c.logon(0.0)
        wire(self.c, self.g, 0.0)
        wire(self.g, self.c, 0.0)

    def test_logon(self):
        self.assertEqual((self.c.state, self.g.state), ("ACTIVE", "ACTIVE"))
        self.assertEqual((self.c.next_out, self.g.next_in), (2, 2))

    def test_heartbeat_test_request_timeout(self):
        self.assertIsNone(self.c.tick(1.0))  # sends heartbeat
        self.assertIn(b"35=0", self.c.take_outbox())
        self.assertIsNone(self.c.tick(1.6))  # nothing heard for 1.5 x hb -> TestRequest
        self.assertIn(b"35=1", self.c.take_outbox())
        self.assertEqual(self.c.tick(3.2), "timeout")

    def test_test_request_answered(self):
        self.c.tick(1.6)
        wire(self.c, self.g, 1.6)  # gateway answers with heartbeat carrying the TestReqID
        wire(self.g, self.c, 1.7)
        self.assertIsNone(self.c.test_req_id)
        self.assertIsNone(self.c.tick(3.2))

    def test_lost_messages_are_resent_with_possdup(self):
        for i in range(3):
            self.g.send_app(f.EXEC_REPORT, [(f.CL_ORD_ID, f"o{i}")], 1.0)
        wire(self.g, self.c, 1.0, drop=True)  # all three lost
        self.g.send_app(f.EXEC_REPORT, [(f.CL_ORD_ID, "o3")], 1.1)
        self.assertEqual(wire(self.g, self.c, 1.1), [])  # o3 buffered behind the gap
        self.assertEqual(self.c.stats["gaps"], 1)
        wire(self.c, self.g, 1.1)  # ResendRequest
        got = wire(self.g, self.c, 1.2)
        self.assertEqual([m.get(f.CL_ORD_ID) for m in got], ["o0", "o1", "o2", "o3"])
        self.assertTrue(all(m.poss_dup for m in got[:3]))
        self.assertEqual(self.c.resend_target, 0)

    def test_admin_messages_gap_filled(self):
        self.g.tick(1.0)  # heartbeat (admin) lost
        wire(self.g, self.c, 1.0, drop=True)
        self.g.send_app(f.EXEC_REPORT, [(f.CL_ORD_ID, "x")], 1.1)
        wire(self.g, self.c, 1.1)
        wire(self.c, self.g, 1.1)
        out = self.g.take_outbox()
        self.assertIn(b"35=4", out)  # SequenceReset-GapFill, not a stale heartbeat
        got = []
        for m in f.FixParser().feed(out):
            got += self.c.on_message(m, 1.2)
        self.assertEqual([m.get(f.CL_ORD_ID) for m in got], ["x"])

    def test_messages_sent_while_disconnected_recovered_after_relogon(self):
        self.c.disconnected()
        self.g.disconnected()
        self.c.send_app(f.NEW_ORDER, [(f.CL_ORD_ID, "queued")], 2.0)  # sequenced but not transmitted
        for s in (self.c, self.g):
            s.connected(3.0)
        self.c.logon(3.0)
        wire(self.c, self.g, 3.0)  # logon seq is ahead -> gateway requests resend
        wire(self.g, self.c, 3.0)  # logon reply + ResendRequest
        got = wire(self.c, self.g, 3.1)
        self.assertEqual([m.get(f.CL_ORD_ID) for m in got], ["queued"])
        self.assertEqual(self.g.next_in, self.c.next_out)

    def test_seq_too_low_is_fatal(self):
        raw = f.encode(f.HEARTBEAT, "GW", "CLIENT", 1)
        for m in f.FixParser().feed(raw):
            self.c.on_message(m, 1.0)
        self.assertTrue(self.c.closing)
        self.assertIn(b"MsgSeqNum too low", self.c.take_outbox())

    def test_possdup_duplicate_ignored(self):
        self.g.send_app(f.EXEC_REPORT, [(f.CL_ORD_ID, "a")], 1.0)
        raw = self.g.take_outbox()
        (m,) = f.FixParser().feed(raw)
        self.assertEqual(len(self.c.on_message(m, 1.0)), 1)
        dup = f.encode(f.EXEC_REPORT, "GW", "CLIENT", m.seq, [(f.CL_ORD_ID, "a")], poss_dup=True)
        (d,) = f.FixParser().feed(dup)
        self.assertEqual(self.c.on_message(d, 1.1), [])
        self.assertEqual(self.c.stats["dups_ignored"], 1)


if __name__ == "__main__":
    unittest.main()
