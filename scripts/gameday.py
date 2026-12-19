#!/usr/bin/env python3
"""Game-day drills: run a scripted production incident against a live exchange/handler pair and
produce an incident timeline with measured impact. Output feeds the postmortems in docs/postmortems/.

    python3 scripts/gameday.py line-b-outage
    python3 scripts/gameday.py double-line-burst
    python3 scripts/gameday.py slow-line-a
    python3 scripts/gameday.py hung-gateway
    python3 scripts/gameday.py session-drop-resend
    python3 scripts/gameday.py feed-kill-switch
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from feedguard.harness import Cluster, wait_for  # noqa: E402

T0 = time.time()


def say(msg: str) -> None:
    print(f"T+{time.time() - T0:6.2f}s  {msg}", flush=True)


def health_line(c: Cluster) -> str:
    h = c.health()
    lines = " ".join(f"{n}={'UP' if l['up'] else 'DOWN'}" for n, l in h["lines"].items())
    return f"health={h['status']} {lines} missing={h['missing_msgs']} problems={h['problems']}"


def line_b_outage(c: Cluster) -> None:
    """Line B goes dark for 4 s while line A has 2% packet loss (a degraded NIC / switch port)."""
    c.fault(line="A", drop=0.02)
    say("inject: line A 2% random loss (normally invisible: B covers it)")
    time.sleep(2)
    before = c.status()
    c.fault(line="B", down="true")
    say("inject: line B DOWN")
    wait_for(lambda: not c.health()["lines"]["B"]["up"])
    say("detected: " + health_line(c))
    time.sleep(4)
    during = c.status()
    c.fault(line="B", down="false")
    say("restore: line B up")
    wait_for(lambda: c.health()["status"] == "OK")
    say("resolved: " + health_line(c))
    after = c.status()
    say(f"gaps recovered by retransmit: before outage {before['gaps']['recovered']}, "
        f"during {during['gaps']['recovered'] - before['gaps']['recovered']}, "
        f"after restore {after['gaps']['recovered'] - during['gaps']['recovered']}")


def double_line_burst(c: Cluster) -> None:
    """Both lines lose the same 300 packets (upstream outage) - more than the retransmit window holds."""
    time.sleep(1)
    base = c.status()["snapshots"]["applied"]  # joining late may already have needed one
    c.fault(drop_both=300)
    say("inject: 300 packets lost on BOTH lines (retransmit window = 500 msgs)")
    wait_for(lambda: c.health()["status"] != "OK" or c.status()["snapshots"]["applied"] > base, interval=0.005)
    say("detected: " + health_line(c))
    wait_for(lambda: c.status()["snapshots"]["applied"] > base, timeout=15)
    say("snapshot applied: " + health_line(c))
    wait_for(lambda: c.health()["status"] == "OK")
    say("resolved: " + health_line(c))


def slow_line_a(c: Cluster) -> None:
    """Line A picks up 20 ms of extra latency (congested path); B should take over the race."""
    time.sleep(1)
    s0 = c.status()
    c.fault(line="A", delay_ms=20)
    say("inject: +20 ms delay on line A")
    time.sleep(4)
    s1 = c.status()
    won = {n: s1["first_by_line"].get(n, 0) - s0["first_by_line"].get(n, 0) for n in ("A", "B")}
    tot = sum(won.values()) or 1
    say(f"during delay, first-arrival share: A {won['A'] / tot:.1%}  B {won['B'] / tot:.1%}")
    say(f"p99 line latency bucket (us): {s1['latency_us_p99']}")
    c.fault(line="A", delay_ms=0)
    say("restore: delay removed")


def oms_line(c: Cluster) -> str:
    h = c.oms_health()
    return (f"oms={h['status']} session={h['session']} open={h['open_orders']} pending_acks={h['pending_acks']} "
            f"quotes_pulled={h['quotes_pulled']} problems={h['problems']}")


def hung_gateway(c: Cluster) -> None:
    """The gateway process stops responding (TCP stays up, nothing comes back) for 3 s."""
    time.sleep(2)
    c.gw(silence_s=3)
    say("inject: gateway hung for 3 s (accepts bytes, sends nothing)")
    wait_for(lambda: c.oms_status()["session"]["test_requests_sent"] >= 1, interval=0.01)
    say("TestRequest sent: " + oms_line(c))
    wait_for(lambda: c.oms_health()["status"] == "DOWN", interval=0.01)
    say("detected: " + oms_line(c))
    wait_for(lambda: c.oms_health()["status"] == "OK", timeout=15, interval=0.01)
    say("resolved: " + oms_line(c))
    time.sleep(1)


def session_drop_resend(c: Cluster) -> None:
    """Gateway loses 10 outbound execution reports, then the TCP connection is reset."""
    time.sleep(2)
    c.gw(lose_next=10)
    say("inject: gateway drops the next 10 outbound execution reports")
    wait_for(lambda: c.oms_status()["session"]["possdup_received"] >= 10, interval=0.01)
    say("recovered by ResendRequest: " + oms_line(c))
    time.sleep(1)
    c.gw(drop_connection=1)
    say("inject: TCP connection reset")
    wait_for(lambda: c.oms_status()["disconnects"] >= 1, interval=0.01)
    say("detected: " + oms_line(c))
    wait_for(lambda: c.oms_health()["status"] == "OK", interval=0.01)
    say("resolved: " + oms_line(c))
    time.sleep(1)


def feed_kill_switch(c: Cluster) -> None:
    """Both market-data lines go dark for 2 s while the OMS is quoting."""
    time.sleep(2)
    say("before: " + oms_line(c))
    c.fault(line="A", down="true")
    c.fault(line="B", down="true")
    say("inject: market data lines A and B down")
    wait_for(lambda: c.oms_health()["quotes_pulled"], interval=0.01)
    say("kill switch: " + oms_line(c))
    wait_for(lambda: c.oms_health()["open_orders"] == 0, interval=0.01)
    say("all quotes cancelled: " + oms_line(c))
    time.sleep(1.5)
    c.fault(line="A", down="false")
    c.fault(line="B", down="false")
    say("restore: lines up")
    wait_for(lambda: not c.oms_health()["quotes_pulled"], interval=0.01)
    say("quoting resumed: " + oms_line(c))
    time.sleep(1)


SCENARIOS = {"line-b-outage": line_b_outage, "double-line-burst": double_line_burst, "slow-line-a": slow_line_a,
             "hung-gateway": hung_gateway, "session-drop-resend": session_drop_resend,
             "feed-kill-switch": feed_kill_switch}
ORDER_SCENARIOS = {"hung-gateway", "session-drop-resend", "feed-kill-switch"}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("scenario", choices=sorted(SCENARIOS))
    ap.add_argument("--rate", type=int, default=10_000)
    a = ap.parse_args()
    logs = tempfile.mkdtemp(prefix=f"gameday-{a.scenario}-")
    window = 500 if a.scenario == "double-line-burst" else 200_000
    orders = a.scenario in ORDER_SCENARIOS
    c = Cluster(rate=a.rate, window=window, log_dir=logs, log_level="INFO", orders=orders)
    say(f"cluster up: rate={a.rate} msg/s window={window}; logs in {logs}")
    try:
        SCENARIOS[a.scenario](c)
        rc, v = c.verify()
        st = c.status()
        say(f"verification: {v['result']} at seq {v['exchange']['seq']} ({v['exchange']['orders']} live orders)")
        if orders:
            rc2, vo = c.verify_orders()
            rc = rc or rc2
            say(f"order verification: {vo['result']} ({vo['gateway']['orders']} orders, by status {vo['gateway']['by_status']})")
            print("\n--- oms events ---")
            for e in c.oms_events():
                ts = e.pop("ts")
                print(f"T+{ts - T0:6.2f}s  {json.dumps(e)}")
            o = c.oms_status()
            print("\n--- oms summary ---")
            print(json.dumps({k: o[k] for k in ("orders_sent", "acks", "rejects", "fills", "cancels", "disconnects",
                                                "quote_pulls", "ack_ms_p50", "ack_ms_p99")} | {"session": o["session"]}, indent=1))
            return rc
        print("\n--- handler events ---")
        for e in c.events():
            ts = e.pop("ts")
            print(f"T+{ts - T0:6.2f}s  {json.dumps(e)}")
        print("\n--- summary ---")
        print(json.dumps({k: st[k] for k in ("gaps", "retransmit", "snapshots", "recovery_ms_p50",
                                             "recovery_ms_p99", "latency_us_p99", "book_errors")}, indent=1))
        return rc
    finally:
        c.close()


if __name__ == "__main__":
    sys.exit(main())
