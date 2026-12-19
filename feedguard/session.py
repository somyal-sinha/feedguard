"""FIX session layer: sequencing, heartbeats, gap detection and resend. No I/O; time is passed in.

Both sides of the order-entry connection use this class (initiator = the trading
client, acceptor = the exchange gateway). It implements the parts of the FIX
session protocol an on-call engineer meets in practice:

* every message carries MsgSeqNum; sequence numbers survive reconnects for the
  whole trading day, so messages lost with a dropped TCP connection are
  recovered after the next Logon instead of silently vanishing;
* inbound seq > expected  -> buffer it and send ResendRequest(expected, 0);
* inbound seq < expected  -> duplicate if PossDupFlag=Y, otherwise fatal
  ("MsgSeqNum too low"): Logout, because the two sides disagree about history;
* ResendRequest from the peer -> replay stored application messages with
  PossDupFlag=Y and replace admin messages with SequenceReset-GapFill;
* no traffic for HeartBtInt -> Heartbeat; nothing received for 1.5x HeartBtInt
  -> TestRequest; still nothing -> heartbeat timeout (caller disconnects).
"""
from __future__ import annotations

from typing import Callable

from . import fix as f


class Session:
    def __init__(self, sender: str, target: str, heartbeat: float = 1.0, initiator: bool = True,
                 on_event: Callable[..., None] | None = None, max_store: int = 200_000) -> None:
        self.sender, self.target = sender, target
        self.hb = heartbeat
        self.initiator = initiator
        self.on_event = on_event or (lambda *a, **k: None)
        self.max_store = max_store
        self.next_out = 1
        self.next_in = 1
        self.sent: dict[int, tuple[str, list, str]] = {}  # app messages by seq, for resends
        self.pending: dict[int, tuple[f.FixMsg, bool]] = {}  # out-of-order inbound: seq -> (msg, already handled)
        self.resend_target = 0  # highest seq covered by our outstanding ResendRequest
        self.state = "DISCONNECTED"  # LOGON_SENT, ACTIVE, LOGOUT_SENT
        self.closing = False  # caller should flush the outbox and close
        self.outbox: list[bytes] = []
        self.last_in = self.last_out = 0.0
        self.test_req_id: str | None = None
        self.test_req_at = 0.0
        self._test_req_n = 0
        self.stats = {k: 0 for k in ("sent", "received", "logons", "gaps", "resend_requests_sent",
                                     "resend_requests_served", "resent_msgs", "possdup_received",
                                     "dups_ignored", "test_requests_sent", "heartbeat_timeouts",
                                     "session_rejects", "seq_too_low")}

    # ------------------------------------------------------------ connection lifecycle

    def connected(self, now: float) -> None:
        self.last_in = self.last_out = now
        self.test_req_id = None
        self.pending.clear()
        self.resend_target = 0
        self.closing = False
        self.outbox.clear()

    def disconnected(self) -> None:
        self.state = "DISCONNECTED"
        self.outbox.clear()

    def logon(self, now: float, reset: bool = False) -> None:
        fields: list = [(98, 0), (f.HEARTBT_INT, int(self.hb) if self.hb >= 1 else self.hb)]
        if reset:
            self.next_out = self.next_in = 1
            self.sent.clear()
            fields.append((f.RESET_SEQ_FLAG, "Y"))
        self.state = "LOGON_SENT"
        self._send(f.LOGON, fields, now)

    def logout(self, now: float, text: str = "") -> None:
        self.state = "LOGOUT_SENT"
        self._send(f.LOGOUT, [(f.TEXT, text)] if text else [], now)
        self.closing = True

    def take_outbox(self) -> bytes:
        out = b"".join(self.outbox)
        self.outbox.clear()
        return out

    # ------------------------------------------------------------ sending

    def _send(self, t: str, fields: list, now: float, seq: int | None = None, poss_dup: bool = False,
              orig: str | None = None, transmit: bool = True) -> int:
        s = self.next_out if seq is None else seq
        st = f.utc_timestamp()
        raw = f.encode(t, self.sender, self.target, s, fields, st, poss_dup, orig)
        if seq is None:
            self.next_out += 1
            if t not in f.ADMIN_TYPES:
                self.sent[s] = (t, fields, st)
                if len(self.sent) > self.max_store:
                    del self.sent[min(self.sent)]
        if transmit:
            self.outbox.append(raw)
            self.last_out = now
            self.stats["sent"] += 1
        return s

    def send_app(self, t: str, fields: list, now: float) -> int:
        """Sends an application message. While not logged on it is only stored (and sequenced); the
        peer will see the gap after the next Logon and ask for it, exactly like a message lost in flight."""
        return self._send(t, fields, now, transmit=self.state == "ACTIVE")

    def skip_seq(self, n: int) -> None:
        """Fault injection: consume n sequence numbers without sending anything."""
        self.next_out += n

    # ------------------------------------------------------------ receiving

    def on_message(self, m: f.FixMsg, now: float) -> list[f.FixMsg]:
        """Processes one inbound message; returns application messages that are now deliverable, in order."""
        self.last_in = now
        self.stats["received"] += 1
        if m.poss_dup:
            self.stats["possdup_received"] += 1
        if m.get(f.SENDER) != self.target or m.get(f.TARGET) != self.sender:
            self.on_event("comp_id_mismatch", sender=m.get(f.SENDER), target=m.get(f.TARGET))
            self.logout(now, "CompID problem")
            return []
        delivered: list[f.FixMsg] = []
        t, seq = m.type, m.seq

        if t == f.SEQUENCE_RESET and m.get(f.GAP_FILL) != "Y":  # Reset mode: ignores sequencing
            new = int(m.get(f.NEW_SEQ, "0"))
            if new > self.next_in:
                self.next_in = new
            self._drain(now, delivered)
            return delivered

        if t == f.LOGON and m.get(f.RESET_SEQ_FLAG) == "Y":
            self.next_in = seq
            if not self.initiator:
                self.next_out = 1
                self.sent.clear()

        if seq < self.next_in:
            if m.poss_dup:
                self.stats["dups_ignored"] += 1
                return []
            self.stats["seq_too_low"] += 1
            self.on_event("seq_too_low", level="error", expected=self.next_in, received=seq, msg_type=t)
            self.logout(now, f"MsgSeqNum too low, expecting {self.next_in} but received {seq}")
            return []

        if seq > self.next_in:
            # Session-critical messages are acted on immediately so the session can make progress;
            # they are still recorded so sequence accounting stays exact.
            handled = t in (f.LOGON, f.RESEND_REQUEST, f.LOGOUT, f.TEST_REQUEST)
            if handled:
                self._process(m, now, delivered)
            self.pending[seq] = (m, handled)
            if self.resend_target == 0:
                self.stats["gaps"] += 1
                self.stats["resend_requests_sent"] += 1
                self.resend_target = seq
                self.on_event("seq_gap", expected=self.next_in, received=seq, missing=seq - self.next_in)
                self._send(f.RESEND_REQUEST, [(f.BEGIN_SEQ, self.next_in), (f.END_SEQ, 0)], now)
            return delivered

        self._accept(m, False, now, delivered)
        self._drain(now, delivered)
        return delivered

    def _accept(self, m: f.FixMsg, handled: bool, now: float, delivered: list) -> None:
        if m.type == f.SEQUENCE_RESET:  # GapFill: skip ahead
            self.next_in = max(int(m.get(f.NEW_SEQ, "0")), self.next_in + 1)
            for s in [s for s in self.pending if s < self.next_in]:
                del self.pending[s]
            return
        self.next_in += 1
        if not handled:
            self._process(m, now, delivered)

    def _drain(self, now: float, delivered: list) -> None:
        while self.next_in in self.pending:
            m, handled = self.pending.pop(self.next_in)
            self._accept(m, handled, now, delivered)
        if self.resend_target and self.next_in > self.resend_target:
            self.on_event("gap_filled", level="info", next_in=self.next_in)
            self.resend_target = 0

    def _process(self, m: f.FixMsg, now: float, delivered: list) -> None:
        t = m.type
        if t == f.LOGON:
            if not self.initiator:
                self.hb = float(m.get(f.HEARTBT_INT, self.hb))
                self.state = "ACTIVE"
                self._send(f.LOGON, [(98, 0), (f.HEARTBT_INT, m.get(f.HEARTBT_INT, self.hb))], now)
            else:
                self.state = "ACTIVE"
            self.stats["logons"] += 1
            self.on_event("logon", level="info", next_in=self.next_in, next_out=self.next_out)
        elif t == f.HEARTBEAT:
            if self.test_req_id and m.get(f.TEST_REQ_ID) == self.test_req_id:
                self.test_req_id = None
        elif t == f.TEST_REQUEST:
            self._send(f.HEARTBEAT, [(f.TEST_REQ_ID, m.get(f.TEST_REQ_ID, ""))], now)
        elif t == f.RESEND_REQUEST:
            self._resend(int(m.get(f.BEGIN_SEQ, "1")), int(m.get(f.END_SEQ, "0")), now)
        elif t == f.LOGOUT:
            if self.state != "LOGOUT_SENT":
                self.on_event("peer_logout", text=m.get(f.TEXT, ""))
                self._send(f.LOGOUT, [], now)
            self.state = "DISCONNECTED"
            self.closing = True
        elif t == f.REJECT:
            self.stats["session_rejects"] += 1
            self.on_event("session_reject", ref_seq=m.get(f.REF_SEQ), text=m.get(f.TEXT, ""))
        else:
            delivered.append(m)

    def _resend(self, begin: int, end: int, now: float) -> None:
        last = self.next_out - 1
        if end == 0 or end > last:
            end = last
        self.stats["resend_requests_served"] += 1
        gap_start = None
        n = 0
        for s in range(begin, end + 1):
            if s in self.sent:
                if gap_start is not None:
                    self._send(f.SEQUENCE_RESET, [(f.GAP_FILL, "Y"), (f.NEW_SEQ, s)], now, seq=gap_start, poss_dup=True)
                    gap_start = None
                t, fields, st = self.sent[s]
                self._send(t, fields, now, seq=s, poss_dup=True, orig=st)
                n += 1
            elif gap_start is None:
                gap_start = s
        if gap_start is not None:
            self._send(f.SEQUENCE_RESET, [(f.GAP_FILL, "Y"), (f.NEW_SEQ, end + 1)], now, seq=gap_start, poss_dup=True)
        self.stats["resent_msgs"] += n
        self.on_event("resend_served", level="info", begin=begin, end=end, app_msgs=n)

    # ------------------------------------------------------------ timers

    def tick(self, now: float) -> str | None:
        """Heartbeat / TestRequest housekeeping. Returns "timeout" when the peer is considered dead."""
        if self.state != "ACTIVE":
            return None
        if self.test_req_id is not None and self.last_in > self.test_req_at:
            self.test_req_id = None  # the peer is alive
        if self.test_req_id is None and now - self.last_in >= self.hb * 1.5:
            self._test_req_n += 1
            self.test_req_id = f"TEST-{self._test_req_n}"
            self.test_req_at = now
            self.stats["test_requests_sent"] += 1
            self.on_event("test_request_sent", silent_s=round(now - self.last_in, 3))
            self._send(f.TEST_REQUEST, [(f.TEST_REQ_ID, self.test_req_id)], now)
        elif self.test_req_id is not None and now - self.test_req_at >= self.hb * 1.5:
            self.stats["heartbeat_timeouts"] += 1
            self.on_event("heartbeat_timeout", level="error", silent_s=round(now - self.last_in, 3))
            return "timeout"
        if now - self.last_out >= self.hb:
            self._send(f.HEARTBEAT, [], now)
        return None
