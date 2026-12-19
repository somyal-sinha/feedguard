"""Exchange order-entry gateway simulator (FIX 4.4 acceptor).

* Accepts FIX sessions (one per SenderCompID); sequence numbers persist across
  reconnects for the "trading day", so resend recovery works like a venue's.
* NewOrderSingle -> risk checks (symbol, side, quantity, price, ClOrdID
  uniqueness, per-session throttle) -> ExecutionReport New or Rejected, then
  random partial/full fills. OrderCancelRequest -> Canceled or OrderCancelReject.
* Fault injection over HTTP: drop connections, go silent (hung process),
  lose outbound messages (forces ResendRequest), skip sequence numbers
  (forces GapFill), reject storms, slow acks, refuse logons.
"""
from __future__ import annotations

import hashlib
import heapq
import itertools
import logging
import random
import socket
import socketserver
import struct
import threading
import time
from collections import deque
from dataclasses import asdict, dataclass, field

from . import fix as f
from .metrics import serve_http
from .session import Session

log = logging.getLogger("gateway")

OPEN = {"0", "1"}  # OrdStatus New, PartiallyFilled


@dataclass
class GatewayConfig:
    listen: tuple[str, int] = ("127.0.0.1", 30300)
    control: tuple[str, int] = ("127.0.0.1", 30400)
    comp_id: str = "FGGW"
    symbols: int = 8
    max_qty: int = 10_000
    throttle_per_s: int = 200
    fill_prob: float = 0.4
    seed: int = 2


@dataclass
class GatewayFaults:
    reject_rate: float = 0.0
    ack_delay_ms: float = 0.0
    silence_until: float = 0.0  # monotonic deadline; gateway reads but never answers until then
    lose_next: int = 0  # next N outbound application messages are sequenced but never transmitted
    reject_logon: bool = False


@dataclass
class Order:
    comp: str
    cl_ord_id: str
    order_id: str
    symbol: str
    side: str
    qty: int
    price: str
    status: str = "0"
    cum: int = 0
    acked: bool = False


@dataclass
class GatewayStats:
    logons: int = 0
    orders: int = 0
    acks: int = 0
    rejects: dict = field(default_factory=dict)
    fills: int = 0
    cancels: int = 0
    cancel_rejects: int = 0
    connections_dropped: int = 0
    lost_msgs_injected: int = 0


class Gateway:
    def __init__(self, cfg: GatewayConfig) -> None:
        self.cfg = cfg
        self.lock = threading.RLock()
        self.rnd = random.Random(cfg.seed)
        self.sessions: dict[str, Session] = {}
        self.connected: set[str] = set()
        self.orders: dict[tuple[str, str], Order] = {}
        self.faults = GatewayFaults()
        self.stats = GatewayStats()
        self.drop_epoch = 0
        self.symbols = {f"SIM{i}" for i in range(1, cfg.symbols + 1)}
        self._oid = itertools.count(1)
        self._eid = itertools.count(1)
        self._timers: list = []  # (due, n, comp, fn)
        self._tn = itertools.count()
        self._recent: dict[str, deque] = {}
        self._servers: list = []

    # ------------------------------------------------------------ application logic

    def _later(self, comp: str, delay: float, fn) -> None:
        heapq.heappush(self._timers, (time.monotonic() + delay, next(self._tn), comp, fn))

    def _run_due(self, comp: str, now: float) -> None:
        keep = []
        while self._timers and self._timers[0][0] <= now:
            item = heapq.heappop(self._timers)
            if item[2] == comp:
                item[3](now)
            else:
                keep.append(item)
        for item in keep:
            heapq.heappush(self._timers, item)

    def _send_app(self, s: Session, t: str, fields: list, now: float) -> None:
        if self.faults.lose_next > 0 and s.state == "ACTIVE":
            self.faults.lose_next -= 1
            self.stats.lost_msgs_injected += 1
            s._send(t, fields, now, transmit=False)  # sequenced + stored, never sent: peer sees a gap
            return
        s.send_app(t, fields, now)

    def _exec(self, s: Session, o: Order, exec_type: str, now: float, last_qty: int = 0, text: str = "",
              rej_reason: str | None = None, cl_ord_id: str | None = None, orig: str | None = None) -> None:
        fields = [(f.ORDER_ID, o.order_id), (f.CL_ORD_ID, cl_ord_id or o.cl_ord_id)]
        if orig:
            fields.append((f.ORIG_CL_ORD_ID, orig))
        fields += [(f.EXEC_ID, f"E{next(self._eid)}"), (f.EXEC_TYPE, exec_type), (f.ORD_STATUS, o.status),
                   (f.SYMBOL, o.symbol), (f.SIDE, o.side), (f.ORDER_QTY, o.qty), (f.PRICE, o.price),
                   (f.CUM_QTY, o.cum), (f.LEAVES_QTY, o.qty - o.cum if o.status in OPEN else 0),
                   (f.TRANSACT_TIME, f.utc_timestamp())]
        if last_qty:
            fields += [(f.LAST_QTY, last_qty), (f.LAST_PX, o.price)]
        if rej_reason is not None:
            fields.append((f.ORD_REJ_REASON, rej_reason))
        if text:
            fields.append((f.TEXT, text))
        self._send_app(s, f.EXEC_REPORT, fields, now)

    def _reject(self, s: Session, o: Order, reason: str, code: str, now: float) -> None:
        o.status, o.acked = "8", True
        self.stats.rejects[reason] = self.stats.rejects.get(reason, 0) + 1
        self._exec(s, o, "8", now, text=reason, rej_reason=code)

    def _new_order(self, s: Session, m: f.FixMsg, now: float) -> None:
        comp, cl = s.target, m.get(f.CL_ORD_ID, "")
        if (comp, cl) in self.orders:
            if m.poss_dup:
                return  # resent copy of an order we already have: never execute twice
            o = Order(comp, cl, "NONE", m.get(f.SYMBOL, ""), m.get(f.SIDE, ""), 0, m.get(f.PRICE, "0"))
            self.stats.rejects["duplicate ClOrdID"] = self.stats.rejects.get("duplicate ClOrdID", 0) + 1
            o.status = "8"
            self._exec(s, o, "8", now, text="duplicate ClOrdID", rej_reason="6")
            return
        self.stats.orders += 1
        qty_s = m.get(f.ORDER_QTY, "")
        o = Order(comp, cl, f"O{next(self._oid)}", m.get(f.SYMBOL, ""), m.get(f.SIDE, ""),
                  int(qty_s) if qty_s.isdigit() else 0, m.get(f.PRICE, ""))
        self.orders[(comp, cl)] = o
        try:
            px_ok = float(o.price) > 0
        except ValueError:
            px_ok = False
        q = self._recent.setdefault(comp, deque())
        while q and now - q[0] > 1.0:
            q.popleft()
        q.append(now)
        if o.symbol not in self.symbols:
            return self._reject(s, o, "unknown symbol", "1", now)
        if o.side not in ("1", "2"):
            return self._reject(s, o, "invalid side", "99", now)
        if not 0 < o.qty <= self.cfg.max_qty:
            return self._reject(s, o, "invalid quantity", "13", now)
        if not px_ok:
            return self._reject(s, o, "invalid price", "99", now)
        if len(q) > self.cfg.throttle_per_s:
            return self._reject(s, o, "throttle exceeded", "99", now)
        if self.faults.reject_rate and self.rnd.random() < self.faults.reject_rate:
            return self._reject(s, o, "risk limit breached", "3", now)

        def ack(t: float) -> None:
            o.acked = True
            self.stats.acks += 1
            self._exec(s, o, "0", t)
            if self.rnd.random() < self.cfg.fill_prob:
                self._later(comp, self.rnd.uniform(0.005, 0.05), fill)

        def fill(t: float) -> None:
            if o.status not in OPEN:
                return
            leaves = o.qty - o.cum
            q_ = leaves if leaves <= 10 or self.rnd.random() < 0.5 else self.rnd.randint(1, leaves - 1)
            o.cum += q_
            o.status = "2" if o.cum == o.qty else "1"
            self.stats.fills += 1
            self._exec(s, o, "F", t, last_qty=q_)
            if o.status == "1" and self.rnd.random() < 0.5:
                self._later(comp, self.rnd.uniform(0.005, 0.05), fill)

        if self.faults.ack_delay_ms > 0:
            self._later(comp, self.faults.ack_delay_ms / 1000.0, ack)
        else:
            ack(now)

    def _cancel(self, s: Session, m: f.FixMsg, now: float) -> None:
        comp, cl, orig = s.target, m.get(f.CL_ORD_ID, ""), m.get(f.ORIG_CL_ORD_ID, "")
        if m.poss_dup and (comp, "cxl:" + cl) in self.orders:
            return
        self.orders[(comp, "cxl:" + cl)] = Order(comp, cl, "-", "", "", 0, "0", status="-")  # remember the request
        o = self.orders.get((comp, orig))
        if o is not None and not o.acked:
            self._later(comp, self.faults.ack_delay_ms / 1000.0 + 0.001, lambda t: self._cancel_now(s, o, cl, orig, t))
            return
        self._cancel_now(s, o, cl, orig, now)

    def _cancel_now(self, s: Session, o: Order | None, cl: str, orig: str, now: float) -> None:
        if o is None or o.status not in OPEN:
            self.stats.cancel_rejects += 1
            fields = [(f.ORDER_ID, o.order_id if o else "NONE"), (f.CL_ORD_ID, cl), (f.ORIG_CL_ORD_ID, orig),
                      (f.ORD_STATUS, o.status if o else "8"), (434, 1),
                      (f.CXL_REJ_REASON, 1 if o is None else 0), (f.TEXT, "unknown order" if o is None else "too late to cancel")]
            self._send_app(s, f.CANCEL_REJECT, fields, now)
            return
        o.status = "4"
        self.stats.cancels += 1
        self._exec(s, o, "4", now, cl_ord_id=cl, orig=orig)

    def on_app(self, s: Session, m: f.FixMsg, now: float) -> None:
        if m.type == f.NEW_ORDER:
            self._new_order(s, m, now)
        elif m.type == f.CANCEL_REQUEST:
            self._cancel(s, m, now)
        else:
            s._send(f.REJECT, [(f.REF_SEQ, m.seq), (f.SESSION_REJECT_REASON, 11), (f.TEXT, f"unsupported MsgType {m.type}")], now)

    # ------------------------------------------------------------ connection handling

    def _event(self, comp: str):
        def ev(name: str, level: str = "warning", **kw) -> None:
            getattr(log, level)("%s comp=%s %s", name, comp, " ".join(f"{k}={v}" for k, v in kw.items()))
        return ev

    def handle_connection(self, sock: socket.socket, peer) -> None:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.settimeout(0.005)
        parser = f.FixParser()
        s: Session | None = None
        comp = None
        epoch = self.drop_epoch
        abrupt = False
        try:
            while True:
                try:
                    data = sock.recv(65536)
                    if not data:
                        break
                except socket.timeout:
                    data = b""
                now = time.monotonic()
                with self.lock:
                    if self.drop_epoch != epoch:
                        abrupt = True
                        break
                    if self.faults.silence_until > now:
                        continue  # hung: swallow input, answer nothing, send no heartbeats
                    for m in parser.feed(data) if data else []:
                        if s is None:
                            if m.type != f.LOGON or m.get(f.TARGET) != self.cfg.comp_id:
                                log.warning("first message from %s is not a Logon to %s; closing", peer, self.cfg.comp_id)
                                return
                            comp = m.get(f.SENDER)
                            if self.faults.reject_logon or comp in self.connected:
                                why = "logons disabled" if self.faults.reject_logon else "already logged on"
                                sock.sendall(f.encode(f.LOGOUT, self.cfg.comp_id, comp, 1, [(f.TEXT, why)]))
                                log.warning("refused logon from %s: %s", comp, why)
                                return
                            s = self.sessions.get(comp)
                            if s is None:
                                s = self.sessions[comp] = Session(self.cfg.comp_id, comp, initiator=False,
                                                                  on_event=self._event(comp))
                            s.connected(now)
                            self.connected.add(comp)
                            self.stats.logons += 1
                        for app in s.on_message(m, now):
                            self.on_app(s, app, now)
                    if s is None:
                        continue
                    self._run_due(comp, now)
                    if s.tick(now) == "timeout":
                        break
                    out = s.take_outbox()
                    closing = s.closing
                if out:
                    sock.sendall(out)
                if closing:
                    break
        except (OSError, f.FixError) as e:
            log.warning("connection %s (%s) error: %s", peer, comp, e)
        finally:
            with self.lock:
                if s is not None:
                    s.disconnected()
                    self.connected.discard(comp)
            if abrupt:  # RST instead of FIN, like a crashed process or a dropped path
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            sock.close()
            log.info("session %s disconnected%s", comp, " (injected drop)" if abrupt else "")

    # ------------------------------------------------------------ control API / services

    def order_digest(self, comp: str | None = None) -> dict:
        h = hashlib.sha256()
        counts: dict[str, int] = {}
        n = 0
        for (c, cl), o in sorted(self.orders.items()):
            if o.status == "-" or (comp and c != comp):
                continue
            h.update(f"{cl},{o.status},{o.cum};".encode())
            counts[o.status] = counts.get(o.status, 0) + 1
            n += 1
        return {"orders": n, "by_status": counts, "digest": h.hexdigest()}

    def _routes(self) -> dict:
        def status(q):
            with self.lock:
                return 200, {
                    "faults": {**asdict(self.faults), "silent_for_s": max(0.0, round(self.faults.silence_until - time.monotonic(), 3))},
                    "stats": asdict(self.stats),
                    "sessions": {c: {"connected": c in self.connected, "state": s.state, "next_in": s.next_in,
                                     "next_out": s.next_out, **s.stats} for c, s in self.sessions.items()},
                }

        def fault(q):
            with self.lock:
                if "reject_rate" in q:
                    self.faults.reject_rate = float(q["reject_rate"])
                if "ack_delay_ms" in q:
                    self.faults.ack_delay_ms = float(q["ack_delay_ms"])
                if "silence_s" in q:
                    self.faults.silence_until = time.monotonic() + float(q["silence_s"])
                if "lose_next" in q:
                    self.faults.lose_next += int(q["lose_next"])
                if "seq_gap" in q:
                    for s in self.sessions.values():
                        s.skip_seq(int(q["seq_gap"]))
                if "reject_logon" in q:
                    self.faults.reject_logon = q["reject_logon"].lower() in ("1", "true", "yes")
                if "fill_prob" in q:
                    self.cfg.fill_prob = float(q["fill_prob"])
                if q.get("drop_connection", "0") in ("1", "true", "yes"):
                    self.drop_epoch += 1
                    self.stats.connections_dropped += len(self.connected)
                log.warning("fault injection: %s", q)
            return status(q)

        def clear(q):
            with self.lock:
                self.faults = GatewayFaults()
            return status(q)

        def orders(q):
            with self.lock:
                return 200, self.order_digest(q.get("comp"))

        return {"/status": status, "/fault": fault, "/clear": clear, "/orders": orders}

    def start(self) -> None:
        gw = self

        class H(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                gw.handle_connection(self.request, self.client_address)

        class Srv(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True

        srv = Srv(self.cfg.listen, H)
        threading.Thread(target=srv.serve_forever, name="gateway", daemon=True).start()
        self._servers += [srv, serve_http(*self.cfg.control, self._routes())]
        log.info("gateway %s up: FIX on %s:%d, control http %s:%d", self.cfg.comp_id, *self.cfg.listen, *self.cfg.control)

    def stop(self) -> None:
        for s in self._servers:
            s.shutdown()
            s.server_close()
