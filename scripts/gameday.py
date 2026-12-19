#!/usr/bin/env python3
"""Game-day drills: run a scripted production incident against a live exchange/handler pair and
produce an incident timeline with measured impact. Output feeds the postmortems in docs/postmortems/.

    python3 scripts/gameday.py line-b-outage
    python3 scripts/gameday.py double-line-burst
    python3 scripts/gameday.py slow-line-a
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


SCENARIOS = {"line-b-outage": line_b_outage, "double-line-burst": double_line_burst, "slow-line-a": slow_line_a}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("scenario", choices=sorted(SCENARIOS))
    ap.add_argument("--rate", type=int, default=10_000)
    a = ap.parse_args()
    logs = tempfile.mkdtemp(prefix=f"gameday-{a.scenario}-")
    window = 500 if a.scenario == "double-line-burst" else 200_000
    c = Cluster(rate=a.rate, window=window, log_dir=logs, log_level="INFO")
    say(f"cluster up: rate={a.rate} msg/s window={window}; logs in {logs}")
    try:
        SCENARIOS[a.scenario](c)
        rc, v = c.verify()
        st = c.status()
        say(f"verification: {v['result']} at seq {v['exchange']['seq']} ({v['exchange']['orders']} live orders)")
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
