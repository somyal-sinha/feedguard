"""Exchange + feed handler + gateway + OMS as real processes; FIX session faults and the market-data kill switch."""
import time
import unittest

from feedguard.harness import Cluster, wait_for


class OrderEntryEndToEnd(unittest.TestCase):
    def setUp(self):
        self.c = Cluster(orders=True)

    def tearDown(self):
        self.c.close()

    def assert_orders_match(self, min_orders=50):
        rc, out = self.c.verify_orders()
        self.assertEqual(rc, 0, out)
        self.assertEqual(out["result"], "MATCH")
        self.assertGreaterEqual(out["gateway"]["orders"], min_orders)
        return out

    def test_steady_state(self):
        time.sleep(2)
        st = self.c.oms_status()
        self.assertGreater(st["acks"], 40)
        self.assertGreater(st["fills"], 0)
        self.assertEqual(st["disconnects"], 0)
        self.assert_orders_match()

    def test_lost_gateway_messages_recovered_by_resend(self):
        time.sleep(1)
        self.c.gw(lose_next=8)
        wait_for(lambda: self.c.oms_status()["session"]["gaps"] >= 1)
        wait_for(lambda: self.c.oms_status()["session"]["possdup_received"] >= 8)
        self.assertEqual(self.c.oms_status()["disconnects"], 0)
        self.assert_orders_match()

    def test_sequence_gap_is_gap_filled(self):
        time.sleep(1)
        self.c.gw(seq_gap=20)
        wait_for(lambda: self.c.oms_status()["session"]["gaps"] >= 1)
        time.sleep(0.5)
        self.assertEqual(self.c.oms_health()["status"], "OK")
        self.assert_orders_match()

    def test_dropped_connection_reconnects_without_losing_orders(self):
        time.sleep(1)
        self.c.gw(drop_connection=1)
        wait_for(lambda: self.c.oms_status()["disconnects"] >= 1)
        wait_for(lambda: self.c.oms_health()["status"] == "OK")
        time.sleep(1)
        self.assert_orders_match()

    def test_hung_gateway_detected_by_test_request(self):
        time.sleep(1)
        self.c.gw(silence_s=2.5)
        wait_for(lambda: self.c.oms_status()["session"]["heartbeat_timeouts"] >= 1, timeout=6)
        self.assertEqual(self.c.oms_health()["status"], "DOWN")
        self.assertGreaterEqual(self.c.oms_status()["session"]["test_requests_sent"], 1)
        wait_for(lambda: self.c.oms_health()["status"] == "OK", timeout=10)
        self.assert_orders_match()

    def test_reject_storm_degrades_health(self):
        self.c.gw(reject_rate=0.8)
        wait_for(lambda: any("reject rate" in p for p in self.c.oms_health()["problems"]))
        self.c.gw(reject_rate=0)
        self.assertGreater(sum(self.c.oms_status()["rejects"].values()), 10)
        self.assert_orders_match(min_orders=20)

    def test_feed_outage_pulls_quotes_then_resumes(self):
        time.sleep(1)
        self.c.fault(line="A", down="true")
        self.c.fault(line="B", down="true")
        wait_for(lambda: self.c.oms_health()["quotes_pulled"])
        wait_for(lambda: self.c.oms_health()["open_orders"] == 0)  # every quote cancelled
        sent = self.c.oms_status()["orders_sent"]
        time.sleep(0.5)
        self.assertEqual(self.c.oms_status()["orders_sent"], sent)  # nothing new while blind
        self.c.fault(line="A", down="false")
        self.c.fault(line="B", down="false")
        wait_for(lambda: not self.c.oms_health()["quotes_pulled"])
        wait_for(lambda: self.c.oms_status()["orders_sent"] > sent)
        self.assert_orders_match()


if __name__ == "__main__":
    unittest.main()
