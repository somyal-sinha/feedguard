"""Runs the real exchange and handler as processes over loopback multicast and injects faults."""
import time
import unittest
import urllib.request

from feedguard.harness import Cluster, wait_for


class EndToEnd(unittest.TestCase):
    def setUp(self):
        self.c = None

    def tearDown(self):
        if self.c:
            self.c.close()

    def assert_books_match(self):
        rc, out = self.c.verify()
        self.assertEqual(rc, 0, out)
        self.assertEqual(out["result"], "MATCH")
        self.assertGreater(out["exchange"]["seq"], 1000)
        st = self.c.status()
        self.assertEqual(st["book_errors"], 0)
        return st

    def test_independent_loss_on_both_lines(self):
        self.c = Cluster()
        self.c.fault(line="A", drop=0.15)
        self.c.fault(line="B", drop=0.15)
        time.sleep(3)
        st = self.assert_books_match()
        # Most single-line losses are covered by the other line; losses on both need retransmission.
        self.assertGreater(st["first_by_line"].get("B", 0), 0)
        self.assertGreater(st["gaps"]["recovered"], 0)
        self.assertGreater(st["retransmit"]["msgs"], 0)

    def test_gap_on_both_lines_is_retransmitted(self):
        self.c = Cluster()
        time.sleep(0.5)
        self.c.fault(drop_both=30)
        wait_for(lambda: self.c.status()["gaps"]["recovered"] >= 1)
        st = self.assert_books_match()
        self.assertEqual(st["snapshots"]["applied"], 0)

    def test_line_down_degrades_then_recovers(self):
        self.c = Cluster()
        self.c.fault(line="B", down="true")
        h = wait_for(lambda: (lambda h: h if not h["lines"]["B"]["up"] else None)(self.c.health()))
        self.assertEqual(h["status"], "DEGRADED")
        self.assertIn("single line", h["problems"][0])
        self.c.fault(line="B", down="false")
        wait_for(lambda: self.c.health()["status"] == "OK")
        self.assert_books_match()

    def test_both_lines_down_reports_down(self):
        self.c = Cluster()
        self.c.fault(line="A", down="true")
        self.c.fault(line="B", down="true")
        wait_for(lambda: self.c.health()["status"] == "DOWN")
        self.c.fault(line="A", down="false")
        self.c.fault(line="B", down="false")
        wait_for(lambda: self.c.health()["status"] == "OK")
        self.assert_books_match()

    def test_gap_beyond_retransmit_window_uses_snapshot(self):
        self.c = Cluster(window=500)
        time.sleep(0.5)
        self.c.fault(drop_both=300)  # ~1500 msgs (5 per packet at 5k msg/s) lost on both lines > 500-msg window
        wait_for(lambda: self.c.status()["snapshots"]["applied"] >= 1)
        self.assert_books_match()

    def test_late_joiner_catches_up(self):
        self.c = Cluster(start_handler=False)
        time.sleep(1.5)  # handler misses the first ~7500 messages
        self.c.start_handler()
        st = self.assert_books_match()
        self.assertGreater(st["retransmit"]["msgs"] + st["snapshots"]["applied"], 0)

    def test_metrics_endpoint_is_prometheus_text(self):
        self.c = Cluster()
        time.sleep(1)
        with urllib.request.urlopen(f"http://{self.c.http}/metrics", timeout=3) as r:
            text = r.read().decode()
        for name in ("feedguard_line_up{line=\"A\"} 1", "feedguard_health 0", "feedguard_gap_recovery_ms_bucket",
                     "# TYPE feedguard_msgs_delivered_total counter"):
            self.assertIn(name, text)


if __name__ == "__main__":
    unittest.main()
