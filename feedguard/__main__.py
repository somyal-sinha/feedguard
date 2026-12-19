"""Command line: python -m feedguard {exchange,handler,gateway,oms,chaos,gwchaos,verify,verify-orders,top} ..."""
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
from .gateway import Gateway, GatewayConfig
from .handler import FeedHandler, HandlerConfig
from .oms import Oms, OmsConfig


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


def cmd_gateway(a) -> int:
    gw = Gateway(GatewayConfig(listen=hostport(a.listen), control=hostport(a.control), comp_id=a.comp_id,
                               throttle_per_s=a.throttle, fill_prob=a.fill_prob))
    gw.start()
    run_until_signal(gw.stop)
    return 0


def cmd_oms(a) -> int:
    o = Oms(OmsConfig(gateway=hostport(a.gateway), comp_id=a.comp_id, target=a.target, heartbeat=a.heartbeat,
                      http=hostport(a.http), handler=None if a.handler == "none" else a.handler, rate=a.rate,
                      max_open=a.max_open))
    t = threading.Thread(target=o.run, name="oms", daemon=True)
    t.start()
    run_until_signal(o.stop)
    t.join(2)
    return 0


def cmd_gwchaos(a) -> int:
    q = {
        "drop": {"drop_connection": 1},
        "silence": {"silence_s": a.seconds},
        "lose": {"lose_next": a.n},
        "seqgap": {"seq_gap": a.n},
        "rejects": {"reject_rate": a.rate},
        "slowack": {"ack_delay_ms": a.ms},
        "refuse-logon": {"reject_logon": 1},
        "allow-logon": {"reject_logon": 0},
    }.get(a.action)
    if a.action == "clear":
        url = f"http://{a.control}/clear"
    elif a.action == "status":
        url = f"http://{a.control}/status"
    else:
        url = f"http://{a.control}/fault?" + "&".join(f"{k}={v}" for k, v in q.items())
    print(json.dumps(http_json(url), indent=1))
    return 0


def cmd_verify_orders(a) -> int:
    """Pauses quoting, waits for every order to be acknowledged, and compares the OMS's view of each
    order (status + filled quantity) with the gateway's."""
    http_json(f"http://{a.oms}/pause?on=1")
    try:
        deadline = time.monotonic() + a.timeout
        while True:
            time.sleep(0.3)  # let in-flight fills/cancels land
            o = http_json(f"http://{a.oms}/orders")
            g = http_json(f"http://{a.control}/orders?comp={a.comp_id}")
            if (o["pending"] == 0 and o["digest"] == g["digest"]) or time.monotonic() > deadline:
                break
    finally:
        if not a.keep_paused:
            http_json(f"http://{a.oms}/pause?on=0")
    ok = o["pending"] == 0 and o["digest"] == g["digest"]
    print(json.dumps({"result": "MATCH" if ok else "MISMATCH", "gateway": g, "oms": o}, indent=1))
    return 0 if ok else 1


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
        if a.oms:
            try:
                o = http_json(f"http://{a.oms}/status")
                oh = o["health"]
                oc = {"OK": "32", "DEGRADED": "33", "DOWN": "31"}[oh["status"]]
                out.append("")
                out.append(f"ORDER SESSION  status \033[1;{oc}m{oh['status']}\033[0m  session {oh['session']}  "
                           f"seq out/in {o['session']['next_out']}/{o['session']['next_in']}")
                for p_ in oh["problems"]:
                    out.append(f"  ! {p_}")
                rej = sum(o["rejects"].values())
                out.append(f"orders {o['orders_sent']:,}  acks {o['acks']:,}  rejects {rej:,}  fills {o['fills']:,}  "
                           f"cancels {o['cancels']:,}  open {oh['open_orders']}  pending acks {oh['pending_acks']}")
                out.append(f"ack latency p50 <= {o['ack_ms_p50']} ms  p99 <= {o['ack_ms_p99']} ms   "
                           f"disconnects {o['disconnects']}  seq gaps {o['session']['gaps']}  "
                           f"quote pulls {o['quote_pulls']}")
                for e in http_json(f"http://{a.oms}/events?n=4"):
                    out.append("  " + time.strftime("%H:%M:%S", time.localtime(e.pop("ts"))) + " " + json.dumps(e))
            except OSError as e:
                out.append(f"ORDER SESSION  oms {a.oms} unreachable: {e}")
        out.append("")
        out.append("recent feed events:")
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
    t.add_argument("--oms", default="127.0.0.1:9102", help="order manager to show (empty to hide)")
    t.add_argument("--interval", type=float, default=1.0)
    t.add_argument("--once", action="store_true")
    t.set_defaults(fn=cmd_top)

    g = sub.add_parser("gateway", help="run the exchange order-entry gateway (FIX acceptor)")
    g.add_argument("--listen", default="127.0.0.1:30300")
    g.add_argument("--control", default="127.0.0.1:30400", help="HTTP fault-injection/control API")
    g.add_argument("--comp-id", default="FGGW")
    g.add_argument("--throttle", type=int, default=200, help="max new orders per second per session")
    g.add_argument("--fill-prob", type=float, default=0.4)
    g.set_defaults(fn=cmd_gateway)

    o = sub.add_parser("oms", help="run the order manager / quoting client (FIX initiator)")
    o.add_argument("--gateway", default="127.0.0.1:30300")
    o.add_argument("--comp-id", default="TRADER1")
    o.add_argument("--target", default="FGGW")
    o.add_argument("--heartbeat", type=float, default=1.0)
    o.add_argument("--http", default="127.0.0.1:9102")
    o.add_argument("--handler", default="127.0.0.1:9101", help="feed handler for prices/trust, or 'none'")
    o.add_argument("--rate", type=float, default=20.0, help="new orders per second")
    o.add_argument("--max-open", type=int, default=40)
    o.set_defaults(fn=cmd_oms)

    gc = sub.add_parser("gwchaos", help="inject faults into the running gateway")
    gc.add_argument("action", choices=["drop", "silence", "lose", "seqgap", "rejects", "slowack", "refuse-logon",
                                       "allow-logon", "clear", "status"])
    gc.add_argument("--seconds", type=float, default=3.0)
    gc.add_argument("--n", type=int, default=5, help="messages for lose/seqgap")
    gc.add_argument("--rate", type=float, default=0.5, help="reject probability")
    gc.add_argument("--ms", type=float, default=200.0, help="ack delay")
    gc.add_argument("--control", default="127.0.0.1:30400")
    gc.set_defaults(fn=cmd_gwchaos)

    vo = sub.add_parser("verify-orders", help="check that the OMS and gateway agree on every order")
    vo.add_argument("--oms", default="127.0.0.1:9102")
    vo.add_argument("--control", default="127.0.0.1:30400")
    vo.add_argument("--comp-id", default="TRADER1")
    vo.add_argument("--timeout", type=float, default=8.0)
    vo.add_argument("--keep-paused", action="store_true")
    vo.set_defaults(fn=cmd_verify_orders)

    a = ap.parse_args(argv)
    logging.basicConfig(level=a.log_level.upper(), format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
