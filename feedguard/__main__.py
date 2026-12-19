"""Command line: python -m feedguard {exchange,handler,chaos,verify,top} ..."""
from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import threading
import time
import urllib.request

from .exchange import Exchange, ExchangeConfig
from .handler import FeedHandler, HandlerConfig


def hostport(s: str) -> tuple[str, int]:
    host, _, port = s.rpartition(":")
    return host, int(port)


def http_json(url: str, timeout: float = 2.0):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read())


def run_until_signal(stop) -> None:
    ev = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: ev.set())
    ev.wait()
    stop()


def cmd_exchange(a) -> int:
    ex = Exchange(ExchangeConfig(
        line_a=hostport(a.line_a), line_b=hostport(a.line_b), iface=a.iface, recovery=hostport(a.recovery),
        control=hostport(a.control), rate=a.rate, instruments=a.instruments, window=a.window, seed=a.seed,
    ))
    ex.start_services()
    t = threading.Thread(target=ex.run, name="publisher", daemon=True)
    t.start()
    run_until_signal(ex.stop)
    t.join(2)
    return 0


def cmd_handler(a) -> int:
    h = FeedHandler(HandlerConfig(
        line_a=hostport(a.line_a), line_b=hostport(a.line_b), iface=a.iface, recovery=hostport(a.recovery),
        http=hostport(a.http), stale_after=a.stale_after, gap_timeout=a.gap_timeout_ms / 1000.0,
    ))
    t = threading.Thread(target=h.run, name="handler", daemon=True)
    t.start()
    run_until_signal(h.stop)
    t.join(2)
    return 0


def cmd_chaos(a) -> int:
    base = f"http://{a.control}"
    if a.action == "clear":
        url = f"{base}/clear"
    elif a.action == "status":
        url = f"{base}/status"
    elif a.action == "pause":
        url = f"{base}/pause?on=1"
    elif a.action == "resume":
        url = f"{base}/pause?on=0"
    elif a.action == "gap":
        url = f"{base}/fault?drop_both={a.packets}"
    else:
        q = {"line": a.line}
        if a.action == "drop":
            q["drop"] = a.prob
        elif a.action == "burst":
            q["burst"] = a.packets
        elif a.action == "delay":
            q["delay_ms"] = a.ms
        elif a.action == "down":
            q["down"] = 1
        elif a.action == "up":
            q["down"] = 0
        url = f"{base}/fault?" + "&".join(f"{k}={v}" for k, v in q.items())
    print(json.dumps(http_json(url), indent=1))
    return 0


def cmd_verify(a) -> int:
    """Pauses the exchange, waits for the handler to catch up, and compares order-level book digests."""
    ctl, hdl = f"http://{a.control}", f"http://{a.handler}"
    http_json(f"{ctl}/pause?on=1")
    try:
        ex = http_json(f"{ctl}/digest")
        deadline = time.monotonic() + a.timeout
        while True:
            h = http_json(f"{hdl}/digest")
            if h["seq"] >= ex["seq"] or time.monotonic() > deadline:
                break
            time.sleep(0.05)
    finally:
        if not a.keep_paused:
            http_json(f"{ctl}/pause?on=0")
    ok = h["seq"] == ex["seq"] and h["digest"] == ex["digest"]
    print(json.dumps({"result": "MATCH" if ok else "MISMATCH", "exchange": ex, "handler": h}, indent=1))
    return 0 if ok else 1


def cmd_top(a) -> int:
    """Refreshing terminal view of handler health, for the on-call screen."""
    hdl = f"http://{a.handler}"
    prev, prev_t = None, None
    while True:
        try:
            s = http_json(f"{hdl}/status")
            ev = http_json(f"{hdl}/events?n=8")
        except OSError as e:
            print(f"handler {a.handler} unreachable: {e}")
            if a.once:
                return 2
            time.sleep(a.interval)
            continue
        now = time.monotonic()
        rate = (s["delivered"] - prev) / (now - prev_t) if prev is not None else 0.0
        prev, prev_t = s["delivered"], now
        h = s["health"]
        color = {"OK": "32", "DEGRADED": "33", "DOWN": "31"}[h["status"]]
        out = [f"\033[2J\033[HFeedGuard  {time.strftime('%H:%M:%S')}  status \033[1;{color}m{h['status']}\033[0m"]
        for p_ in h["problems"]:
            out.append(f"  ! {p_}")
        out.append(f"next_seq {h['next_seq']}  missing {h['missing_msgs']}  msgs/s {rate:,.0f}  orders {s['orders']}")
        for n, l in h["lines"].items():
            st = "UP " if l["up"] else "DOWN"
            out.append(f"  line {n}: {st}  last pkt {l['last_packet_age_s']}s  won {s['first_by_line'].get(n, 0):,}"
                       f"  p99 latency <= {s['latency_us_p99'][n]} us")
        g = s["gaps"]
        out.append(f"gaps: detected {g['detected']}  healed by other line {g['healed_by_other_line']}  "
                   f"recovered {g['recovered']}  (p50 {s['recovery_ms_p50']} ms, p99 {s['recovery_ms_p99']} ms)")
        out.append(f"retransmit: {s['retransmit']['requests']} requests, {s['retransmit']['msgs']} msgs   "
                   f"snapshots: {s['snapshots']['applied']}   book errors: {s['book_errors']}")
        out.append("recent events:")
        for e in ev[-8:]:
            out.append("  " + time.strftime("%H:%M:%S", time.localtime(e.pop("ts"))) + " " + json.dumps(e))
        print("\n".join(out), flush=True)
        if a.once:
            return 0
        time.sleep(a.interval)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="feedguard", description=__doc__)
    ap.add_argument("--log-level", default="INFO")
    sub = ap.add_subparsers(dest="cmd", required=True)

    def lines(sp):
        sp.add_argument("--line-a", default="239.10.10.1:30001", help="multicast group:port of line A")
        sp.add_argument("--line-b", default="239.10.10.2:30002", help="multicast group:port of line B")
        sp.add_argument("--iface", default="127.0.0.1", help="IPv4 address of the interface to use for multicast")
        sp.add_argument("--recovery", default="127.0.0.1:30100", help="retransmit/snapshot TCP service")

    e = sub.add_parser("exchange", help="run the exchange simulator")
    lines(e)
    e.add_argument("--control", default="127.0.0.1:30200", help="HTTP fault-injection/control API")
    e.add_argument("--rate", type=int, default=20_000, help="messages per second")
    e.add_argument("--instruments", type=int, default=8)
    e.add_argument("--window", type=int, default=200_000, help="messages retained for retransmission")
    e.add_argument("--seed", type=int, default=1)
    e.set_defaults(fn=cmd_exchange)

    h = sub.add_parser("handler", help="run the feed handler")
    lines(h)
    h.add_argument("--http", default="127.0.0.1:9101", help="metrics/health endpoint")
    h.add_argument("--stale-after", type=float, default=1.0, help="seconds without packets before a line is down")
    h.add_argument("--gap-timeout-ms", type=float, default=3.0, help="wait for the other line before requesting")
    h.set_defaults(fn=cmd_handler)

    c = sub.add_parser("chaos", help="inject faults into the running exchange")
    c.add_argument("action", choices=["drop", "burst", "delay", "down", "up", "gap", "pause", "resume", "clear", "status"])
    c.add_argument("--line", default="A", choices=["A", "B"])
    c.add_argument("--prob", type=float, default=0.1, help="drop probability")
    c.add_argument("--packets", type=int, default=10, help="packets for burst/gap")
    c.add_argument("--ms", type=float, default=5.0, help="delay in ms")
    c.add_argument("--control", default="127.0.0.1:30200")
    c.set_defaults(fn=cmd_chaos)

    v = sub.add_parser("verify", help="check that the handler's book matches the exchange's")
    v.add_argument("--control", default="127.0.0.1:30200")
    v.add_argument("--handler", default="127.0.0.1:9101")
    v.add_argument("--timeout", type=float, default=5.0)
    v.add_argument("--keep-paused", action="store_true")
    v.set_defaults(fn=cmd_verify)

    t = sub.add_parser("top", help="live terminal dashboard for a handler")
    t.add_argument("--handler", default="127.0.0.1:9101")
    t.add_argument("--interval", type=float, default=1.0)
    t.add_argument("--once", action="store_true")
    t.set_defaults(fn=cmd_top)

    a = ap.parse_args(argv)
    logging.basicConfig(level=a.log_level.upper(), format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
