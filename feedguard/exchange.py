"""Exchange simulator: publishes a sequenced order-book feed on two multicast lines.

* Generates realistic order flow (adds / modifies / deletes / executions) for
  several instruments from a seeded RNG, at a target message rate.
* Publishes every packet on line A and line B (separate multicast groups).
* Serves gap recovery over TCP: retransmission of a sequence range from a
  bounded in-memory window, or a full book snapshot.
* Exposes a control API to inject faults per line (random loss, burst loss,
  extra delay, line down) or on both lines at once (forces a real gap), so
  failure handling can be demonstrated and tested without root.
"""
from __future__ import annotations

import heapq
import logging
import random
import socket
import socketserver
import struct
import threading
import time
from collections import deque
from dataclasses import asdict, dataclass, field

from . import protocol as p
from .book import Book
from .metrics import serve_http
from .net import mcast_sender, recv_exact

log = logging.getLogger("exchange")


@dataclass
class ExchangeConfig:
    line_a: tuple[str, int] = ("239.10.10.1", 30001)
    line_b: tuple[str, int] = ("239.10.10.2", 30002)
    iface: str = "127.0.0.1"
    ttl: int = 1
    recovery: tuple[str, int] = ("127.0.0.1", 30100)
    control: tuple[str, int] = ("127.0.0.1", 30200)
    rate: int = 20_000  # messages per second
    instruments: int = 8
    max_orders: int = 20_000
    window: int = 200_000  # messages kept for retransmission
    heartbeat_interval: float = 0.25
    max_msgs_per_packet: int = 40
    seed: int = 1
    channel: int = 1


@dataclass
class LineFault:
    drop: float = 0.0  # probability each packet is lost
    burst: int = 0  # drop the next N packets
    delay_ms: float = 0.0  # extra one-way delay
    down: bool = False


@dataclass
class ExchangeStats:
    published_msgs: int = 0
    packets: dict = field(default_factory=lambda: {"A": 0, "B": 0})
    dropped: dict = field(default_factory=lambda: {"A": 0, "B": 0})
    heartbeats: int = 0
    retransmit_requests: int = 0
    retransmitted_msgs: int = 0
    snapshot_requests: int = 0
    too_old: int = 0


class Exchange:
    def __init__(self, cfg: ExchangeConfig) -> None:
        self.cfg = cfg
        self.lock = threading.Lock()
        self.rnd = random.Random(cfg.seed)
        self.book = Book()
        self.seq = 0  # last published sequence number
        self.store: deque[bytes] = deque(maxlen=cfg.window)  # encoded messages, store[i] has seq store_first+i
        self.store_first = 1
        self.faults = {"A": LineFault(), "B": LineFault()}
        self.drop_both = 0
        self.paused = False
        self.stats = ExchangeStats()
        self._next_oid = 1
        self._next_trade = 1
        self._live: list[int] = []  # live order ids, for O(1) random choice
        self._live_pos: dict[int, int] = {}
        self._mids = {i: 10_000 + 500 * i for i in range(1, cfg.instruments + 1)}
        self._delayed: list = []  # heap of (due, n, line, packet)
        self._n = 0
        self._stop = threading.Event()
        self.sock = mcast_sender(cfg.iface, cfg.ttl)
        self._servers: list = []

    # ------------------------------------------------------------ order flow

    def _track(self, oid: int) -> None:
        self._live_pos[oid] = len(self._live)
        self._live.append(oid)

    def _untrack(self, oid: int) -> None:
        i = self._live_pos.pop(oid)
        last = self._live.pop()
        if last != oid:
            self._live[i] = last
            self._live_pos[last] = i

    def _gen(self) -> p.Message:
        r = self.rnd.random()
        n = len(self._live)
        if n == 0 or (r < 0.45 and n < self.cfg.max_orders):
            ins = self.rnd.randint(1, self.cfg.instruments)
            self._mids[ins] += self.rnd.choice((-1, 0, 0, 1))
            side = "B" if self.rnd.random() < 0.5 else "S"
            off = self.rnd.randint(1, 12)
            price = self._mids[ins] - off if side == "B" else self._mids[ins] + off
            oid = self._next_oid
            self._next_oid += 1
            self._track(oid)
            return p.Add(oid, ins, side, price, self.rnd.randint(1, 50) * 10)
        oid = self._live[self.rnd.randrange(n)]
        ins, side, price, qty = self.book.orders[oid]
        if r < 0.75:
            self._untrack(oid)
            return p.Delete(oid)
        if r < 0.87:
            new_px = price + self.rnd.choice((-1, 1))
            return p.Modify(oid, new_px, max(10, qty + self.rnd.choice((-10, 10))))
        fill = self.rnd.randint(1, qty)
        if fill == qty:
            self._untrack(oid)
        tid = self._next_trade
        self._next_trade += 1
        return p.Execute(oid, fill, tid)

    # ------------------------------------------------------------ publishing

    def _send(self, line: str, pkt: bytes, now: float) -> None:
        f = self.faults[line]
        if f.down:
            self.stats.dropped[line] += 1
            return
        if f.burst > 0:
            f.burst -= 1
            self.stats.dropped[line] += 1
            return
        if f.drop and self.rnd.random() < f.drop:
            self.stats.dropped[line] += 1
            return
        if f.delay_ms > 0:
            self._n += 1
            heapq.heappush(self._delayed, (now + f.delay_ms / 1000.0, self._n, line, pkt))
            return
        self._xmit(line, pkt)

    def _xmit(self, line: str, pkt: bytes) -> None:
        addr = self.cfg.line_a if line == "A" else self.cfg.line_b
        try:
            self.sock.sendto(pkt, addr)
            self.stats.packets[line] += 1
        except OSError as e:  # e.g. ENOBUFS under extreme load: that is packet loss too
            self.stats.dropped[line] += 1
            log.warning("send on line %s failed: %s", line, e)

    def _publish(self, msgs: list[bytes], now: float) -> None:
        pkt = p.encode_packet(self.seq - len(msgs) + 1 if msgs else self.seq + 1, msgs, time.time_ns(), self.cfg.channel)
        if msgs and self.drop_both > 0:  # a genuine gap: neither line carries this packet
            self.drop_both -= 1
            self.stats.dropped["A"] += 1
            self.stats.dropped["B"] += 1
            return
        for line in ("A", "B"):
            self._send(line, pkt, now)

    def step(self, n_msgs: int, now: float) -> None:
        """Generates and publishes n_msgs messages (in packets)."""
        with self.lock:
            batch: list[bytes] = []
            size = p.HEADER.size
            for _ in range(n_msgs):
                m = self._gen()
                self.book.apply(m)
                enc = p.encode_message(m)
                if batch and (len(batch) >= self.cfg.max_msgs_per_packet or size + len(enc) > p.MAX_PACKET):
                    self._publish(batch, now)
                    batch, size = [], p.HEADER.size
                self.seq += 1
                if len(self.store) == self.store.maxlen:
                    self.store_first += 1
                self.store.append(enc)
                batch.append(enc)
                size += len(enc)
                self.stats.published_msgs += 1
            if batch:
                self._publish(batch, now)

    def heartbeat(self, now: float) -> None:
        with self.lock:
            self._publish([], now)
            self.stats.heartbeats += 1

    def flush_delayed(self, now: float) -> None:
        while self._delayed and self._delayed[0][0] <= now:
            _, _, line, pkt = heapq.heappop(self._delayed)
            self._xmit(line, pkt)

    def run(self) -> None:
        """Paced publishing loop (1 ms ticks)."""
        start = time.monotonic()
        published = 0
        last_hb = 0.0
        while not self._stop.is_set():
            now = time.monotonic()
            if self.paused:
                start, published = now, 0  # don't burst to "catch up" after a pause
            else:
                due = int((now - start) * self.cfg.rate) - published
                if due > 0:
                    due = min(due, 5_000)
                    self.step(due, now)
                    published += due
                    last_hb = now
            if now - last_hb >= self.cfg.heartbeat_interval:
                self.heartbeat(now)
                last_hb = now
            self.flush_delayed(now)
            time.sleep(0.001)

    # ------------------------------------------------------------ recovery service

    def retransmit(self, start: int, count: int) -> tuple[int, int, list[bytes]]:
        with self.lock:
            self.stats.retransmit_requests += 1
            if start < self.store_first:
                self.stats.too_old += 1
                return p.STATUS_TOO_OLD, self.store_first, []
            if start > self.seq:
                return p.STATUS_FUTURE, self.seq, []
            end = min(start + count - 1, self.seq)
            base = start - self.store_first
            msgs = [self.store[base + i] for i in range(end - start + 1)]
            self.stats.retransmitted_msgs += len(msgs)
            return p.STATUS_OK, start, msgs

    def snapshot(self) -> tuple[int, list[bytes]]:
        with self.lock:
            self.stats.snapshot_requests += 1
            return self.seq, [p.encode_message(a) for a in self.book.snapshot()]

    def _recovery_server(self) -> socketserver.ThreadingTCPServer:
        ex = self

        class H(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                s: socket.socket = self.request
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                while True:
                    try:
                        kind, seq, count = p.REQ.unpack(recv_exact(s, p.REQ.size))
                    except (ConnectionError, OSError, struct.error):
                        return
                    if kind == ord("R"):
                        status, first, msgs = ex.retransmit(seq, count)
                    elif kind == ord("S"):
                        first, msgs = ex.snapshot()
                        status = p.STATUS_OK
                    else:
                        return
                    s.sendall(p.RESP.pack(status, first, len(msgs)) + b"".join(msgs))

        class Srv(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True

        srv = Srv(self.cfg.recovery, H)
        threading.Thread(target=srv.serve_forever, name="recovery", daemon=True).start()
        return srv

    # ------------------------------------------------------------ control API

    def _routes(self) -> dict:
        def status(q):
            with self.lock:
                return 200, {
                    "seq": self.seq,
                    "store_first": self.store_first,
                    "orders": len(self.book.orders),
                    "paused": self.paused,
                    "drop_both_pending": self.drop_both,
                    "faults": {k: asdict(v) for k, v in self.faults.items()},
                    "stats": asdict(self.stats),
                }

        def fault(q):
            with self.lock:
                if "drop_both" in q:
                    self.drop_both += int(q["drop_both"])
                line = q.get("line", "").upper()
                if line:
                    if line not in self.faults:
                        return 400, {"error": "line must be A or B"}
                    f = self.faults[line]
                    if "drop" in q:
                        f.drop = float(q["drop"])
                    if "burst" in q:
                        f.burst += int(q["burst"])
                    if "delay_ms" in q:
                        f.delay_ms = float(q["delay_ms"])
                    if "down" in q:
                        f.down = q["down"].lower() in ("1", "true", "yes")
                log.warning("fault injection: %s", q)
            return status(q)

        def clear(q):
            with self.lock:
                self.faults = {"A": LineFault(), "B": LineFault()}
                self.drop_both = 0
            log.warning("faults cleared")
            return status(q)

        def pause(q):
            self.paused = q.get("on", "1") in ("1", "true", "yes")
            return status(q)

        def digest(q):
            with self.lock:
                return 200, {"seq": self.seq, "digest": self.book.digest(), "orders": len(self.book.orders)}

        return {"/status": status, "/fault": fault, "/clear": clear, "/pause": pause, "/digest": digest}

    # ------------------------------------------------------------ lifecycle

    def start_services(self) -> None:
        self._servers.append(self._recovery_server())
        self._servers.append(serve_http(*self.cfg.control, self._routes()))
        log.info(
            "exchange up: line A %s:%d, line B %s:%d via %s, recovery tcp %s:%d, control http %s:%d, %d msg/s",
            *self.cfg.line_a, *self.cfg.line_b, self.cfg.iface, *self.cfg.recovery, *self.cfg.control, self.cfg.rate,
        )

    def stop(self) -> None:
        self._stop.set()
        for s in self._servers:
            s.shutdown()
            s.server_close()
