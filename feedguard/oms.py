"""Order manager (FIX initiator) with order-session monitoring and a market-data kill switch.

* Keeps a FIX session to the gateway up: logon, heartbeats, TestRequest,
  heartbeat-timeout detection, reconnect with backoff, sequence-gap recovery.
* Tracks every order from send to final state and measures send -> ack latency.
* Runs a simple quoting strategy that prices off the FeedGuard handler's book.
  If the handler says the book cannot be trusted (feed down, gap not closing,
  snapshot rebuild), it **pulls its quotes** (cancels every open order) and
  stops sending until the feed is healthy again: market-data problems are
  turned into the right trading action automatically.
* Exports /metrics, /health, /orders, /events, /status like the handler.
"""
from __future__ import annotations

import hashlib
import json
import logging
import random
import select
import socket
import threading
import time
import urllib.request
from dataclasses import dataclass, field

from . import fix as f
from .metrics import Exposition, Histogram, serve_http
from .session import Session

log = logging.getLogger("oms")

ACK_BUCKETS_MS = [0.25, 0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000]
FINAL = {"FILLED", "CANCELED", "REJECTED"}
STATUS_CODE = {"NEW": "0", "PARTIALLY_FILLED": "1", "FILLED": "2", "CANCELED": "4", "REJECTED": "8"}
FIX_STATUS = {v: k for k, v in STATUS_CODE.items()}


@dataclass
class OmsConfig:
    gateway: tuple[str, int] = ("127.0.0.1", 30300)
    comp_id: str = "TRADER1"
    target: str = "FGGW"
    heartbeat: float = 1.0
    http: tuple[str, int] = ("127.0.0.1", 9102)
    handler: str | None = "127.0.0.1:9101"  # FeedGuard handler for prices + trust; None = trade blind
    rate: float = 20.0  # new orders per second
    max_open: int = 40
    symbols: int = 8
    seed: int = 3
    logon_timeout: float = 2.0
    ack_alarm_ms: float = 1000.0
    ack_stall_ms: float = 250.0  # stop sending while any order has waited this long for an ack


@dataclass
class Order:
    cl_ord_id: str
    symbol: str
    side: str
    qty: int
    price: str
    sent_at: float
    status: str = "PENDING_NEW"
    cum: int = 0
    acked_at: float | None = None
    reject_reason: str = ""
    cancel_sent: bool = False
    cancel_at: float = 0.0


@dataclass
class OmsStats:
    connects: int = 0
    disconnects: int = 0
    logon_timeouts: int = 0
    orders_sent: int = 0
    acks: int = 0
    rejects: dict = field(default_factory=dict)
    fills: int = 0
    cancels_sent: int = 0
    cancels: int = 0
    cancel_rejects: int = 0
    quote_pulls: int = 0
    flow_pauses: int = 0


class Oms:
    def __init__(self, cfg: OmsConfig) -> None:
        self.cfg = cfg
        self.lock = threading.RLock()
        self.rnd = random.Random(cfg.seed)
        self.session = Session(cfg.comp_id, cfg.target, cfg.heartbeat, initiator=True, on_event=self.event)
        self.parser = f.FixParser()
        self.sock: socket.socket | None = None
        self.orders: dict[str, Order] = {}
        self.open: dict[str, Order] = {}  # insertion order = age
        self.cancel_of: dict[str, str] = {}  # cancel ClOrdID -> original ClOrdID
        self.stats = OmsStats()
        self.ack_ms = Histogram(ACK_BUCKETS_MS)
        self.recent_results: list[bool] = []  # last 200 acks: True = rejected
        self.events: list[dict] = []
        self.started = time.monotonic()
        self.next_connect = 0.0
        self.backoff = 0.2
        self.logon_sent_at = 0.0
        self.down_since = time.monotonic()
        self.quoting = True  # strategy enabled (can be paused via /pause)
        self.quotes_pulled = False
        self.flow_paused = False
        self.md_trusted = cfg.handler is None
        self.md_reason = "no handler configured" if cfg.handler is None else "waiting for first handler poll"
        self.bbo: dict[str, dict] = {}
        self._n = 0
        self._next_order_at = 0.0
        self._stop = threading.Event()
        self.http = None

    # ------------------------------------------------------------ events

    def event(self, name: str, level: str = "warning", **fields) -> None:
        if name in ("logon", "gap_filled", "resend_served", "connected", "quotes_resumed", "order_flow_resumed"):
            level = "info" if level == "warning" else level
        self.events.append({"ts": round(time.time(), 3), "event": name, **fields})
        del self.events[:-300]
        getattr(log, level)("%s %s", name, " ".join(f"{k}={v}" for k, v in fields.items()))

    # ------------------------------------------------------------ connection

    def _connect(self, now: float) -> None:
        try:
            s = socket.create_connection(self.cfg.gateway, timeout=1.0)
        except OSError as e:
            self.event("connect_failed", error=e, retry_in_s=round(self.backoff, 2))
            self.next_connect = now + self.backoff
            self.backoff = min(self.backoff * 2, 2.0)
            return
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.setblocking(False)
        self.sock = s
        self.parser = f.FixParser()
        self.stats.connects += 1
        self.session.connected(now)
        self.session.logon(now)
        self.logon_sent_at = now
        self.event("connected", gateway=f"{self.cfg.gateway[0]}:{self.cfg.gateway[1]}", next_out=self.session.next_out)

    def _disconnect(self, now: float, why: str) -> None:
        if self.sock is None:
            return
        try:
            self.sock.close()
        finally:
            self.sock = None
        was_active = self.session.state == "ACTIVE"
        self.session.disconnected()
        self.stats.disconnects += 1
        if was_active:
            self.down_since = now
        self.event("session_down", level="error", reason=why, pending_acks=self._pending_acks())
        self.next_connect = now + self.backoff
        self.backoff = min(self.backoff * 2, 2.0)

    def _flush(self, now: float) -> None:
        out = self.session.take_outbox()
        if out and self.sock is not None:
            try:
                self.sock.sendall(out)
            except OSError as e:
                self._disconnect(now, f"send failed: {e}")

    # ------------------------------------------------------------ orders

    def _new_order(self, now: float) -> None:
        sym = f"SIM{self.rnd.randint(1, self.cfg.symbols)}"
        side = "1" if self.rnd.random() < 0.5 else "2"
        q = self.bbo.get(sym, {})
        level = q.get("bid" if side == "1" else "ask")
        ticks = level[0] if level else 10_000 + self.rnd.randint(-50, 50)
        price = f"{ticks / 100:.2f}"
        self._n += 1
        cl = f"{self.cfg.comp_id}-{int(self.started)}-{self._n}"
        o = Order(cl, sym, side, self.rnd.randint(1, 10) * 10, price, now)
        self.orders[cl] = o
        self.open[cl] = o
        self.stats.orders_sent += 1
        self.session.send_app(f.NEW_ORDER, [(f.CL_ORD_ID, cl), (f.SYMBOL, sym), (f.SIDE, side), (f.ORDER_QTY, o.qty),
                                            (f.ORD_TYPE, "2"), (f.PRICE, price), (f.TRANSACT_TIME, f.utc_timestamp())], now)

    def _cancel(self, o: Order, now: float) -> None:
        if o.cancel_sent:
            return
        o.cancel_sent = True
        o.cancel_at = now
        self._n += 1
        cl = f"{o.cl_ord_id}-X{self._n}"
        self.cancel_of[cl] = o.cl_ord_id
        self.stats.cancels_sent += 1
        self.session.send_app(f.CANCEL_REQUEST, [(f.CL_ORD_ID, cl), (f.ORIG_CL_ORD_ID, o.cl_ord_id), (f.SYMBOL, o.symbol),
                                                 (f.SIDE, o.side), (f.TRANSACT_TIME, f.utc_timestamp())], now)

    def _finish(self, o: Order) -> None:
        self.open.pop(o.cl_ord_id, None)

    def _on_app(self, m: f.FixMsg, now: float) -> None:
        if m.type == f.CANCEL_REJECT:
            orig = self.cancel_of.get(m.get(f.CL_ORD_ID, ""), m.get(f.ORIG_CL_ORD_ID, ""))
            o = self.orders.get(orig)
            self.stats.cancel_rejects += 1
            if o is not None:
                o.cancel_sent = o.status in FINAL  # answered; allow another try if still live
            return
        if m.type != f.EXEC_REPORT:
            return
        exec_type, cl = m.get(f.EXEC_TYPE), m.get(f.CL_ORD_ID, "")
        if exec_type == "4":
            cl = self.cancel_of.get(cl, m.get(f.ORIG_CL_ORD_ID, cl))
        o = self.orders.get(cl)
        if o is None:
            self.event("unknown_order_report", cl_ord_id=cl, exec_type=exec_type)
            return
        if o.acked_at is None and exec_type in ("0", "8"):
            o.acked_at = now
            self.ack_ms.observe((now - o.sent_at) * 1000)
            self.recent_results.append(exec_type == "8")
            del self.recent_results[:-200]
        if exec_type == "0":
            self.stats.acks += 1
            if o.status == "PENDING_NEW":
                o.status = "NEW"
        elif exec_type == "8":
            o.status, o.reject_reason = "REJECTED", m.get(f.TEXT, "unknown")
            self.stats.rejects[o.reject_reason] = self.stats.rejects.get(o.reject_reason, 0) + 1
            self._finish(o)
        elif exec_type == "F":
            self.stats.fills += 1
            o.cum = int(m.get(f.CUM_QTY, o.cum))
            o.status = FIX_STATUS.get(m.get(f.ORD_STATUS, ""), o.status)
            if o.status in FINAL:
                self._finish(o)
        elif exec_type == "4":
            self.stats.cancels += 1
            o.status = "CANCELED"
            o.cum = int(m.get(f.CUM_QTY, o.cum))
            self._finish(o)

    def _waiting(self, now: float) -> list[float]:
        """Ages of requests still waiting for the gateway: unacked new orders and unanswered cancels."""
        ages = []
        for o in self.open.values():
            if o.acked_at is None:
                ages.append(now - o.sent_at)
            elif o.cancel_sent:
                ages.append(now - o.cancel_at)
        return ages

    def _pending_acks(self) -> int:
        return len(self._waiting(time.monotonic()))

    def oldest_pending_ack_ms(self, now: float) -> float:
        ages = self._waiting(now)
        return round(max(ages) * 1000, 1) if ages else 0.0

    # ------------------------------------------------------------ strategy

    def _strategy(self, now: float) -> None:
        if self.session.state != "ACTIVE" or self.md_reason == "waiting for first handler poll":
            self._next_order_at = 0.0
            return
        if not self.md_trusted:
            if not self.quotes_pulled:
                self.quotes_pulled = True
                self.stats.quote_pulls += 1
                live = [o for o in self.open.values() if not o.cancel_sent]
                self.event("quotes_pulled", level="error", reason=self.md_reason, cancelling=len(live))
                for o in live:
                    self._cancel(o, now)
            return
        if self.quotes_pulled:
            self.quotes_pulled = False
            self.event("quotes_resumed")
        if not self.quoting or self.cfg.rate <= 0:
            return
        # If the gateway has stopped acknowledging, anything we send now just queues up and is replayed
        # (possibly much later) after a reconnect. Stop and wait: the session timers will decide.
        stalled = self.oldest_pending_ack_ms(now)
        if stalled > self.cfg.ack_stall_ms:
            if not self.flow_paused:
                self.flow_paused = True
                self.stats.flow_pauses += 1
                self.event("order_flow_paused", oldest_unacked_ms=stalled, pending_acks=self._pending_acks())
            self._next_order_at = 0.0
            return
        if self.flow_paused:
            self.flow_paused = False
            self.event("order_flow_resumed")
        if self._next_order_at == 0.0 or now - self._next_order_at > 0.25:
            self._next_order_at = now  # after any stall, restart the clock: never burst to "catch up"
        while now >= self._next_order_at:
            self._next_order_at += 1.0 / self.cfg.rate
            if len(self.open) >= self.cfg.max_open:  # hard cap on live orders
                live = next((o for o in self.open.values() if not o.cancel_sent and o.acked_at is not None), None)
                if live is not None:
                    self._cancel(live, now)  # replace the oldest quote
                continue
            self._new_order(now)

    def _poll_market_data(self) -> None:
        """Background thread: price + trust from the handler, 5x/s."""
        while not self._stop.is_set():
            try:
                with urllib.request.urlopen(f"http://{self.cfg.handler}/bbo", timeout=0.5) as r:
                    d = json.loads(r.read())
                trusted, reason = d["book_trusted"], "handler reports book not trusted"
                if not trusted:
                    with urllib.request.urlopen(f"http://{self.cfg.handler}/health", timeout=0.5) as r:
                        h = json.loads(r.read())
                    reason = "; ".join(h.get("problems") or [h.get("status", "?")])
            except urllib.error.HTTPError as e:
                d, trusted, reason = {}, False, f"handler health {e.code}"
                try:
                    reason = "; ".join(json.loads(e.read()).get("problems", [])) or reason
                except ValueError:
                    pass
            except (OSError, ValueError) as e:
                d, trusted, reason = {}, False, f"handler unreachable ({e.__class__.__name__})"
            with self.lock:
                self.md_trusted, self.md_reason = trusted, reason
                if d.get("bbo"):
                    self.bbo = d["bbo"]
            self._stop.wait(0.2)

    # ------------------------------------------------------------ main loop

    def run(self) -> None:
        self.http = serve_http(*self.cfg.http, self._routes())
        if self.cfg.handler:
            threading.Thread(target=self._poll_market_data, name="md-poll", daemon=True).start()
        log.info("oms %s up: gateway %s:%d, handler %s, http %s:%d", self.cfg.comp_id, *self.cfg.gateway,
                 self.cfg.handler, *self.cfg.http)
        while not self._stop.is_set():
            if self.sock is not None:
                try:
                    readable, _, _ = select.select([self.sock], [], [], 0.002)
                except (OSError, ValueError):
                    readable = []
            else:
                time.sleep(0.01)
                readable = []
            now = time.monotonic()
            with self.lock:
                if self.sock is None:
                    if now >= self.next_connect:
                        self._connect(now)
                    self._flush(now)
                    continue
                if readable:
                    try:
                        data = self.sock.recv(65536)
                    except (BlockingIOError, InterruptedError):
                        data = None
                    except OSError as e:
                        self._disconnect(now, f"recv failed: {e}")
                        continue
                    if data == b"":
                        self._disconnect(now, "gateway closed the connection")
                        continue
                    try:
                        for m in self.parser.feed(data or b""):
                            for app in self.session.on_message(m, now):
                                self._on_app(app, now)
                    except f.FixError as e:
                        self._disconnect(now, f"garbled FIX: {e}")
                        continue
                    if self.session.state == "ACTIVE" and self.backoff != 0.2:
                        self.backoff = 0.2
                if self.session.state == "LOGON_SENT" and now - self.logon_sent_at > self.cfg.logon_timeout:
                    self.stats.logon_timeouts += 1
                    self._disconnect(now, f"no Logon reply within {self.cfg.logon_timeout}s")
                    continue
                if self.session.tick(now) == "timeout":
                    self._flush(now)
                    self._disconnect(now, "heartbeat timeout: gateway stopped responding")
                    continue
                self._strategy(now)
                self._flush(now)
                if self.session.closing:
                    self._disconnect(now, "session logged out")

    def stop(self) -> None:
        self._stop.set()
        if self.http:
            self.http.shutdown()
            self.http.server_close()

    # ------------------------------------------------------------ health / metrics

    def health(self) -> dict:
        now = time.monotonic()
        problems = []
        active = self.session.state == "ACTIVE"
        if not active:
            problems.append(f"order session down for {now - self.down_since:.1f}s ({self.session.state})")
        if self.quotes_pulled or not self.md_trusted:
            problems.append(f"quotes pulled: {self.md_reason}")
        oldest = self.oldest_pending_ack_ms(now)
        if oldest > self.cfg.ack_alarm_ms:
            problems.append(f"{self._pending_acks()} requests unanswered by the gateway, oldest {oldest:.0f} ms")
        rr = sum(self.recent_results) / len(self.recent_results) if len(self.recent_results) >= 20 else 0.0
        if rr > 0.2:
            problems.append(f"reject rate {rr:.0%} over last {len(self.recent_results)} orders")
        status = "DOWN" if not active else ("DEGRADED" if problems else "OK")
        return {"status": status, "problems": problems, "session": self.session.state,
                "open_orders": len(self.open), "pending_acks": self._pending_acks(),
                "oldest_pending_ack_ms": oldest, "md_trusted": self.md_trusted, "quotes_pulled": self.quotes_pulled}

    def order_digest(self) -> dict:
        h = hashlib.sha256()
        counts: dict[str, int] = {}
        pending = 0
        for cl in sorted(self.orders):
            o = self.orders[cl]
            if o.status == "PENDING_NEW":
                pending += 1
                continue
            code = STATUS_CODE[o.status]
            h.update(f"{cl},{code},{o.cum};".encode())
            counts[code] = counts.get(code, 0) + 1
        return {"orders": len(self.orders) - pending, "pending": pending, "by_status": counts, "digest": h.hexdigest()}

    def metrics(self) -> str:
        now = time.monotonic()
        e = Exposition("feedguard_oms")
        s, st = self.session.stats, self.stats
        e.gauge("session_up", "1 when the FIX session is logged on", int(self.session.state == "ACTIVE"))
        e.counter("connects_total", "TCP connections made to the gateway", st.connects)
        e.counter("disconnects_total", "Session drops", st.disconnects)
        e.counter("logons_total", "Successful logons", s["logons"])
        e.counter("logon_timeouts_total", "Logons not answered in time", st.logon_timeouts)
        e.counter("heartbeat_timeouts_total", "Sessions dropped because the gateway stopped responding", s["heartbeat_timeouts"])
        e.counter("test_requests_sent_total", "TestRequests sent after silence", s["test_requests_sent"])
        e.counter("seq_gaps_total", "Inbound sequence gaps detected", s["gaps"])
        e.counter("resend_requests_sent_total", "ResendRequests sent", s["resend_requests_sent"])
        e.counter("possdup_received_total", "Messages received with PossDupFlag=Y", s["possdup_received"])
        e.counter("resend_requests_served_total", "ResendRequests from the gateway that we answered", s["resend_requests_served"])
        e.counter("session_rejects_total", "Session-level Reject messages received", s["session_rejects"])
        e.counter("orders_sent_total", "NewOrderSingle sent", st.orders_sent)
        e.counter("acks_total", "Orders accepted", st.acks)
        for reason, n in sorted(st.rejects.items()) or [("none", 0)]:
            e.counter("rejects_total", "Orders rejected, by reason", n, {"reason": reason})
        e.counter("fills_total", "Fill execution reports", st.fills)
        e.counter("cancels_sent_total", "Cancel requests sent", st.cancels_sent)
        e.counter("cancels_total", "Orders cancelled", st.cancels)
        e.counter("cancel_rejects_total", "Cancel requests rejected", st.cancel_rejects)
        e.counter("quote_pulls_total", "Times quotes were pulled because market data was not trusted", st.quote_pulls)
        e.counter("order_flow_pauses_total", "Times sending stopped because acks stalled", st.flow_pauses)
        e.gauge("order_flow_paused", "1 while sending is paused waiting for acks", int(self.flow_paused))
        e.gauge("open_orders", "Orders not in a final state", len(self.open))
        e.gauge("pending_acks", "Orders sent but not yet acknowledged", self._pending_acks())
        e.gauge("oldest_pending_ack_ms", "Age of the oldest unacknowledged order", self.oldest_pending_ack_ms(now))
        e.histogram("ack_latency_ms", "NewOrderSingle to ExecutionReport(New/Rejected)", self.ack_ms)
        e.gauge("market_data_trusted", "1 when the feed handler reports a trustworthy book", int(self.md_trusted))
        e.gauge("quotes_pulled", "1 while quoting is suspended due to market data", int(self.quotes_pulled))
        e.gauge("health", "0 OK, 1 DEGRADED, 2 DOWN", {"OK": 0, "DEGRADED": 1, "DOWN": 2}[self.health()["status"]])
        e.gauge("next_out_seq", "Next outbound MsgSeqNum", self.session.next_out)
        e.gauge("next_in_seq", "Next expected inbound MsgSeqNum", self.session.next_in)
        return e.text()

    def _routes(self) -> dict:
        def metrics(q):
            with self.lock:
                return 200, self.metrics()

        def health(q):
            with self.lock:
                h = self.health()
            return (503 if h["status"] == "DOWN" else 200), h

        def orders(q):
            with self.lock:
                return 200, self.order_digest()

        def events(q):
            with self.lock:
                return 200, self.events[-int(q.get("n", 50)):]

        def pause(q):
            with self.lock:
                self.quoting = q.get("on", "1") not in ("1", "true", "yes")
                return 200, {"quoting": self.quoting}

        def status(q):
            with self.lock:
                st = self.stats
                return 200, {
                    "health": self.health(),
                    "session": {"state": self.session.state, "next_out": self.session.next_out,
                                "next_in": self.session.next_in, **self.session.stats},
                    "orders_sent": st.orders_sent, "acks": st.acks, "rejects": st.rejects, "fills": st.fills,
                    "cancels": st.cancels, "cancel_rejects": st.cancel_rejects, "quote_pulls": st.quote_pulls,
                    "flow_pauses": st.flow_pauses,
                    "disconnects": st.disconnects, "logon_timeouts": st.logon_timeouts,
                    "ack_ms_p50": self.ack_ms.quantile(0.5), "ack_ms_p99": self.ack_ms.quantile(0.99),
                    "quoting": self.quoting,
                }

        return {"/metrics": metrics, "/health": health, "/orders": orders, "/events": events, "/pause": pause,
                "/status": status}
