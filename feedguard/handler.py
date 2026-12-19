"""Feed handler: receives lines A and B, arbitrates, recovers gaps, builds the book, exports health.

Threads:
  main      - non-blocking multicast receive, arbitration, book updates
  recovery  - blocking TCP retransmit/snapshot requests, kept off the hot path
  http      - /metrics (Prometheus), /health, /book, /digest, /status
"""
from __future__ import annotations

import logging
import queue
import selectors
import socket
import struct
import threading
import time
from dataclasses import dataclass, field

from . import protocol as p
from .arbiter import Arbiter
from .book import Book, BookIntegrityError
from .metrics import Exposition, Histogram, serve_http
from .net import mcast_receiver, recv_exact

log = logging.getLogger("handler")

LATENCY_BUCKETS_US = [10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 25000, 50000, 100000, 250000, 1e6]
RECOVERY_BUCKETS_MS = [0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000]


@dataclass
class HandlerConfig:
    line_a: tuple[str, int] = ("239.10.10.1", 30001)
    line_b: tuple[str, int] = ("239.10.10.2", 30002)
    iface: str = "127.0.0.1"
    recovery: tuple[str, int] = ("127.0.0.1", 30100)
    http: tuple[str, int] = ("127.0.0.1", 9101)
    stale_after: float = 1.0  # line considered down after this long without a packet (heartbeats are 0.25 s)
    gap_timeout: float = 0.003
    retry_timeout: float = 0.25
    max_retries: int = 3
    start_seq: int = 1


@dataclass
class LineState:
    name: str
    packets: int = 0
    bytes: int = 0
    heartbeats: int = 0
    decode_errors: int = 0
    last_rx: float = 0.0
    up: bool = False
    transitions: int = 0
    latency_us: Histogram = field(default_factory=lambda: Histogram(LATENCY_BUCKETS_US))


class RecoveryClient(threading.Thread):
    """Persistent TCP connection to the recovery service; one request at a time."""

    def __init__(self, addr: tuple[str, int], wake: socket.socket) -> None:
        super().__init__(name="recovery", daemon=True)
        self.addr = addr
        self.wake = wake
        self.requests: queue.Queue = queue.Queue()
        self.results: queue.Queue = queue.Queue()
        self.sock: socket.socket | None = None
        self.busy = False

    def submit(self, req: tuple) -> None:
        self.busy = True
        self.requests.put(req)

    def _call(self, req: tuple) -> tuple:
        if self.sock is None:
            self.sock = socket.create_connection(self.addr, timeout=2.0)
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if req[0] == "R":
            self.sock.sendall(p.REQ.pack(ord("R"), req[1], req[2]))
        else:
            self.sock.sendall(p.REQ.pack(ord("S"), 0, 0))
        status, first, n = p.RESP.unpack(recv_exact(self.sock, p.RESP.size))
        msgs = []
        for _ in range(n):
            hdr = recv_exact(self.sock, 2)
            (length,) = struct.unpack("<H", hdr)
            m, _ = p.decode_message(hdr + recv_exact(self.sock, length - 2))
            msgs.append(m)
        return status, first, msgs

    def run(self) -> None:
        while True:
            req = self.requests.get()
            t0 = time.monotonic()
            try:
                status, first, msgs = self._call(req)
                self.results.put((req, status, first, msgs, time.monotonic() - t0, None))
            except (OSError, ConnectionError, p.ProtocolError) as e:
                if self.sock is not None:
                    self.sock.close()
                    self.sock = None
                self.results.put((req, None, 0, [], time.monotonic() - t0, e))
            self.busy = False
            try:
                self.wake.send(b"x")
            except OSError:
                pass


class FeedHandler:
    def __init__(self, cfg: HandlerConfig) -> None:
        self.cfg = cfg
        self.lock = threading.RLock()  # guards book/arbiter/stats against the HTTP thread
        self.book = Book()
        self.arb = Arbiter(
            next_seq=cfg.start_seq,
            gap_timeout=cfg.gap_timeout,
            retry_timeout=cfg.retry_timeout,
            max_retries=cfg.max_retries,
            on_event=self.event,
        )
        self.lines = {"A": LineState("A"), "B": LineState("B")}
        self.addrs = {"A": cfg.line_a, "B": cfg.line_b}
        self.socks: dict[str, socket.socket] = {}
        self._wake_r, self._wake_w = socket.socketpair()
        self._wake_r.setblocking(False)
        self.recovery = RecoveryClient(cfg.recovery, self._wake_w)
        self.recovery_ms = Histogram(RECOVERY_BUCKETS_MS)
        self.request_ms = Histogram(RECOVERY_BUCKETS_MS)
        self.recovery_failures = 0
        self.book_errors = 0
        self.last_book_error = ""
        self.events: list[dict] = []  # recent events, newest last
        self.started = time.monotonic()
        self._stop = threading.Event()
        self.http = None

    # ------------------------------------------------------------ events

    LEVELS = {"retransmit_request": logging.INFO, "gap_recovered": logging.INFO, "snapshot_applied": logging.INFO}

    def event(self, name: str, level: int | None = None, **fields) -> None:
        if level is None:
            level = self.LEVELS.get(name, logging.WARNING)
        rec = {"ts": round(time.time(), 3), "event": name, **fields}
        self.events.append(rec)
        del self.events[:-200]
        log.log(level, "%s %s", name, " ".join(f"{k}={v}" for k, v in fields.items()))

    # ------------------------------------------------------------ data path

    def _apply(self, delivered: list) -> None:
        for seq, m in delivered:
            try:
                self.book.apply(m)
            except BookIntegrityError as e:
                self.book_errors += 1
                self.last_book_error = str(e)
                self.event("book_integrity_error", level=logging.ERROR, seq=seq, error=e)
                self.arb.want_snapshot = True  # the book can no longer be trusted: rebuild it

    def _on_datagram(self, line: str, data: bytes, now: float) -> None:
        ls = self.lines[line]
        ls.packets += 1
        ls.bytes += len(data)
        ls.last_rx = now
        if not ls.up:
            ls.up = True
            ls.transitions += 1
            self.event("line_up", level=logging.INFO, line=line)
        try:
            pkt = p.decode_packet(data)
        except p.ProtocolError as e:
            ls.decode_errors += 1
            self.event("decode_error", line=line, error=e, size=len(data))
            return
        lat = (time.time_ns() - pkt.send_ts) / 1000.0
        ls.latency_us.observe(max(0.0, lat))
        if pkt.is_heartbeat:
            ls.heartbeats += 1
            self._apply(self.arb.on_heartbeat(line, pkt.seq, now))
        else:
            self._apply(self.arb.on_packet(line, pkt.seq, pkt.msgs, now))

    def _on_recovery_result(self, res: tuple, now: float) -> None:
        req, status, first, msgs, secs, err = res
        self.request_ms.observe(secs * 1000)
        if err is not None:
            self.recovery_failures += 1
            self.event("recovery_request_failed", request=req[0], error=err)
            self.arb.on_request_failed(now)
            return
        if req[0] == "S":
            self.book.reset(msgs)
            self.event("snapshot_received", level=logging.INFO, last_seq=first, orders=len(msgs))
            self._apply(self.arb.on_snapshot(first, now))
        elif status == p.STATUS_OK:
            self._apply(self.arb.on_retransmit(first, msgs, now))
        elif status == p.STATUS_TOO_OLD:
            self.arb.on_too_old(first, now)
        else:  # not published yet (we saw a heartbeat that raced ahead); just retry later
            self.arb.on_request_failed(now)

    def _check_lines(self, now: float) -> None:
        for ls in self.lines.values():
            if ls.up and now - ls.last_rx > self.cfg.stale_after:
                ls.up = False
                ls.transitions += 1
                self.event("line_stale", level=logging.ERROR, line=ls.name, silent_for_s=round(now - ls.last_rx, 3))

    def run(self) -> None:
        for name, (group, port) in self.addrs.items():
            self.socks[name] = mcast_receiver(group, port, self.cfg.iface)
        self.recovery.start()
        self.http = serve_http(*self.cfg.http, self._routes())
        log.info("handler up: A=%s:%d B=%s:%d iface=%s recovery=%s:%d http=%s:%d",
                 *self.cfg.line_a, *self.cfg.line_b, self.cfg.iface, *self.cfg.recovery, *self.cfg.http)

        sel = selectors.DefaultSelector()
        for name, s in self.socks.items():
            sel.register(s, selectors.EVENT_READ, name)
        sel.register(self._wake_r, selectors.EVENT_READ, None)
        last_check = 0.0
        while not self._stop.is_set():
            ready = sel.select(timeout=0.001)
            now = time.monotonic()
            with self.lock:
                for key, _ in ready:
                    if key.data is None:
                        try:
                            self._wake_r.recv(4096)
                        except BlockingIOError:
                            pass
                        continue
                    sock = key.fileobj
                    for _ in range(256):  # drain the socket, bounded so the other line is not starved
                        try:
                            data = sock.recv(65535)
                        except BlockingIOError:
                            break
                        self._on_datagram(key.data, data, now)
                while True:
                    try:
                        res = self.recovery.results.get_nowait()
                    except queue.Empty:
                        break
                    self._on_recovery_result(res, now)
                if self.arb.in_gap or self.arb.want_snapshot:
                    if not self.recovery.busy:
                        for req in self.arb.due_requests(now):
                            if req[0] == "S":
                                self.event("snapshot_requested", next_seq=self.arb.next_seq)
                            self.recovery.submit(req)
                # Move end-to-end recovery times of closed gaps into the histogram.
                rs = self.arb.stats.recovery_seconds
                for secs in rs:
                    self.recovery_ms.observe(secs * 1000)
                rs.clear()
                if now - last_check >= 0.1:
                    last_check = now
                    self._check_lines(now)
        sel.close()

    def stop(self) -> None:
        self._stop.set()
        if self.http:
            self.http.shutdown()
            self.http.server_close()

    # ------------------------------------------------------------ health / metrics

    def health(self) -> dict:
        now = time.monotonic()
        up = [n for n, ls in self.lines.items() if ls.up]
        problems = []
        if not up:
            problems.append("no line is receiving data")
        elif len(up) < 2:
            problems.append(f"running on a single line ({up[0]}): no redundancy")
        if self.arb.in_gap and now - (self.arb.gap_open_at or now) > 1.0:
            problems.append(f"gap open for {now - self.arb.gap_open_at:.1f}s at seq {self.arb.next_seq}")
        if self.arb.want_snapshot:
            problems.append("book being rebuilt from snapshot")
        status = "DOWN" if not up else ("DEGRADED" if problems else "OK")
        # Safe to trade on? A short gap (being filled within ~100 ms) is normal; anything longer is not.
        gap_age = now - self.arb.gap_open_at if self.arb.in_gap else 0.0
        trusted = bool(up) and gap_age < 0.1 and not self.arb.want_snapshot
        return {
            "status": status,
            "book_trusted": trusted,
            "problems": problems,
            "next_seq": self.arb.next_seq,
            "missing_msgs": self.arb.missing,
            "lines": {n: {"up": ls.up, "last_packet_age_s": round(now - ls.last_rx, 3) if ls.last_rx else None}
                      for n, ls in self.lines.items()},
        }

    def metrics(self) -> str:
        now = time.monotonic()
        st = self.arb.stats
        e = Exposition("feedguard")
        for n, ls in self.lines.items():
            lb = {"line": n}
            e.gauge("line_up", "1 if the line delivered a packet within stale_after", int(ls.up), lb)
            e.gauge("line_last_packet_age_seconds", "Seconds since the last packet on the line",
                    round(now - ls.last_rx, 6) if ls.last_rx else -1, lb)
            e.counter("line_packets_total", "Packets received", ls.packets, lb)
            e.counter("line_bytes_total", "Bytes received", ls.bytes, lb)
            e.counter("line_heartbeats_total", "Heartbeat packets received", ls.heartbeats, lb)
            e.counter("line_decode_errors_total", "Malformed packets", ls.decode_errors, lb)
            e.counter("line_first_msgs_total", "Messages for which this line won the A/B race",
                      st.first_by_line.get(n, 0), lb)
            e.counter("line_dup_msgs_total", "Messages discarded as already received", st.dups_by_line.get(n, 0), lb)
            e.counter("line_state_changes_total", "Up/down transitions", ls.transitions, lb)
            e.histogram("line_latency_us", "Publisher-to-handler latency (send timestamp to receive)", ls.latency_us, lb)
        e.counter("msgs_delivered_total", "Messages delivered in sequence to the book", st.delivered)
        e.gauge("next_seq", "Next expected sequence number", self.arb.next_seq)
        e.gauge("missing_msgs", "Messages known to exist but not yet received", self.arb.missing)
        e.gauge("reorder_buffer_msgs", "Messages buffered behind a gap", len(self.arb.pending))
        e.gauge("in_gap", "1 while a sequence gap is open", int(self.arb.in_gap))
        e.counter("gaps_detected_total", "Sequence gaps detected", st.gaps_detected)
        e.counter("gaps_healed_total", "Gaps filled by the other line within gap_timeout", st.gaps_healed_by_other_line)
        e.counter("gaps_recovered_total", "Gaps closed via retransmission or snapshot", st.gaps_recovered)
        e.counter("retransmit_requests_total", "Retransmission requests sent", st.retransmit_requests)
        e.counter("retransmitted_msgs_total", "Messages recovered by retransmission", st.retransmitted_msgs)
        e.counter("snapshot_requests_total", "Snapshot requests sent", st.snapshot_requests)
        e.counter("snapshots_applied_total", "Snapshots applied", st.snapshots_applied)
        e.counter("recovery_failures_total", "Recovery requests that failed (service unreachable, timeout)",
                  self.recovery_failures)
        e.histogram("gap_recovery_ms", "Time from gap detection to gap closed, for gaps needing recovery",
                    self.recovery_ms)
        e.histogram("recovery_request_ms", "Round-trip time of recovery requests", self.request_ms)
        e.counter("book_integrity_errors_total", "Messages referencing unknown orders", self.book_errors)
        e.gauge("book_orders", "Live orders in the book", len(self.book.orders))
        e.gauge("health", "0 OK, 1 DEGRADED, 2 DOWN", {"OK": 0, "DEGRADED": 1, "DOWN": 2}[self.health()["status"]])
        e.gauge("uptime_seconds", "Handler uptime", round(now - self.started, 3))
        return e.text()

    def _routes(self) -> dict:
        def metrics(q):
            with self.lock:
                return 200, self.metrics()

        def health(q):
            with self.lock:
                h = self.health()
            return (503 if h["status"] == "DOWN" else 200), h

        def book(q):
            ins = int(q.get("instrument", 1))
            with self.lock:
                bid, ask = self.book.bbo(ins)
                return 200, {"instrument": ins, "bbo": {"bid": bid, "ask": ask}, **self.book.depth(ins, int(q.get("depth", 5)))}

        def bbo(q):
            with self.lock:
                out = {}
                for ins in sorted(self.book.levels):
                    bid, ask = self.book.bbo(ins)
                    out[f"SIM{ins}"] = {"bid": bid, "ask": ask}
                return 200, {"book_trusted": self.health()["book_trusted"], "bbo": out}

        def digest(q):
            with self.lock:
                return 200, {"seq": self.arb.next_seq - 1, "digest": self.book.digest(), "orders": len(self.book.orders)}

        def events(q):
            with self.lock:
                return 200, self.events[-int(q.get("n", 50)):]

        def status(q):
            with self.lock:
                st = self.arb.stats
                return 200, {
                    "health": self.health(),
                    "delivered": st.delivered,
                    "first_by_line": st.first_by_line,
                    "dups_by_line": st.dups_by_line,
                    "gaps": {"detected": st.gaps_detected, "healed_by_other_line": st.gaps_healed_by_other_line,
                             "recovered": st.gaps_recovered},
                    "retransmit": {"requests": st.retransmit_requests, "msgs": st.retransmitted_msgs},
                    "snapshots": {"requested": st.snapshot_requests, "applied": st.snapshots_applied},
                    "recovery_ms_p50": self.recovery_ms.quantile(0.5),
                    "recovery_ms_p99": self.recovery_ms.quantile(0.99),
                    "latency_us_p99": {n: ls.latency_us.quantile(0.99) for n, ls in self.lines.items()},
                    "book_errors": self.book_errors,
                    "orders": len(self.book.orders),
                }

        return {"/metrics": metrics, "/health": health, "/book": book, "/bbo": bbo, "/digest": digest, "/events": events,
                "/status": status}
