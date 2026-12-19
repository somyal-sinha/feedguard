"""Minimal FIX 4.4 tag=value codec (SOH-delimited, BodyLength + CheckSum validated).

Only what the order-entry session needs: no repeating groups, no data dictionary.
"""
from __future__ import annotations

import time
from datetime import datetime, timezone

SOH = "\x01"
BEGIN = "FIX.4.4"

# Tags used by the session and application layers.
BEGIN_STRING, BODY_LENGTH, CHECKSUM, MSG_TYPE = 8, 9, 10, 35
SENDER, TARGET, SEQ, SENDING_TIME, POSS_DUP, ORIG_SENDING_TIME = 49, 56, 34, 52, 43, 122
HEARTBT_INT, TEST_REQ_ID, BEGIN_SEQ, END_SEQ, GAP_FILL, NEW_SEQ = 108, 112, 7, 16, 123, 36
RESET_SEQ_FLAG, TEXT, REF_SEQ, SESSION_REJECT_REASON = 141, 58, 45, 373
CL_ORD_ID, ORIG_CL_ORD_ID, ORDER_ID, EXEC_ID, EXEC_TYPE, ORD_STATUS = 11, 41, 37, 17, 150, 39
SYMBOL, SIDE, ORDER_QTY, PRICE, ORD_TYPE, LAST_QTY, LAST_PX, CUM_QTY, LEAVES_QTY = 55, 54, 38, 44, 40, 32, 31, 14, 151
ORD_REJ_REASON, CXL_REJ_REASON, TRANSACT_TIME = 103, 102, 60

# MsgType values
LOGON, HEARTBEAT, TEST_REQUEST, RESEND_REQUEST, REJECT, SEQUENCE_RESET, LOGOUT = "A", "0", "1", "2", "3", "4", "5"
NEW_ORDER, CANCEL_REQUEST, EXEC_REPORT, CANCEL_REJECT = "D", "F", "8", "9"
ADMIN_TYPES = {LOGON, HEARTBEAT, TEST_REQUEST, RESEND_REQUEST, REJECT, SEQUENCE_RESET, LOGOUT}

MSG_NAMES = {
    LOGON: "Logon", HEARTBEAT: "Heartbeat", TEST_REQUEST: "TestRequest", RESEND_REQUEST: "ResendRequest",
    REJECT: "Reject", SEQUENCE_RESET: "SequenceReset", LOGOUT: "Logout", NEW_ORDER: "NewOrderSingle",
    CANCEL_REQUEST: "OrderCancelRequest", EXEC_REPORT: "ExecutionReport", CANCEL_REJECT: "OrderCancelReject",
}


class FixError(ValueError):
    pass


def utc_timestamp(t: float | None = None) -> str:
    dt = datetime.fromtimestamp(time.time() if t is None else t, tz=timezone.utc)
    return dt.strftime("%Y%m%d-%H:%M:%S.") + f"{dt.microsecond // 1000:03d}"


class FixMsg:
    __slots__ = ("fields", "tags")

    def __init__(self, fields: list[tuple[int, str]]) -> None:
        self.fields = fields
        self.tags = dict(fields)

    def get(self, tag: int, default: str | None = None) -> str | None:
        return self.tags.get(tag, default)

    @property
    def type(self) -> str:
        return self.tags[MSG_TYPE]

    @property
    def seq(self) -> int:
        return int(self.tags[SEQ])

    @property
    def poss_dup(self) -> bool:
        return self.tags.get(POSS_DUP) == "Y"

    def __repr__(self) -> str:
        return "|".join(f"{t}={v}" for t, v in self.fields)


def encode(msg_type: str, sender: str, target: str, seq: int, fields: list[tuple[int, object]] | None = None,
           sending_time: str | None = None, poss_dup: bool = False, orig_sending_time: str | None = None) -> bytes:
    head = [(MSG_TYPE, msg_type), (SENDER, sender), (TARGET, target), (SEQ, seq)]
    if poss_dup:
        head.append((POSS_DUP, "Y"))
    head.append((SENDING_TIME, sending_time or utc_timestamp()))
    if orig_sending_time:
        head.append((ORIG_SENDING_TIME, orig_sending_time))
    body = "".join(f"{t}={v}{SOH}" for t, v in head + list(fields or []))
    msg = f"{BEGIN_STRING}={BEGIN}{SOH}{BODY_LENGTH}={len(body.encode())}{SOH}{body}"
    raw = msg.encode()
    return raw + f"{CHECKSUM}={sum(raw) % 256:03d}{SOH}".encode()


def _parse_fields(raw: bytes) -> list[tuple[int, str]]:
    out = []
    for part in raw.split(b"\x01"):
        if not part:
            continue
        tag, eq, val = part.partition(b"=")
        if not eq or not tag.isdigit():
            raise FixError(f"malformed field {part!r}")
        out.append((int(tag), val.decode("ascii", "replace")))
    return out


class FixParser:
    """Incremental stream parser: feed() bytes, get complete validated messages."""

    MAX_BODY = 64 * 1024

    def __init__(self) -> None:
        self.buf = bytearray()

    def feed(self, data: bytes) -> list[FixMsg]:
        self.buf += data
        out = []
        while True:
            m = self._one()
            if m is None:
                return out
            out.append(m)

    def _one(self) -> FixMsg | None:
        buf = self.buf
        start = buf.find(b"8=")
        if start < 0:
            del buf[:-1]  # keep a trailing "8": it may be the start of the next "8="
            return None
        if start > 0:
            del buf[:start]  # resynchronise on garbage
        hdr_end = buf.find(b"\x01")
        if hdr_end < 0:
            return None
        if bytes(buf[:hdr_end]) != f"8={BEGIN}".encode():
            del buf[:2]
            raise FixError("bad BeginString")
        len_end = buf.find(b"\x01", hdr_end + 1)
        if len_end < 0:
            return None
        len_field = bytes(buf[hdr_end + 1:len_end])
        if not len_field.startswith(b"9=") or not len_field[2:].isdigit():
            del buf[:len_end + 1]
            raise FixError("missing BodyLength")
        body_len = int(len_field[2:])
        if body_len > self.MAX_BODY:
            del buf[:len_end + 1]
            raise FixError(f"BodyLength {body_len} too large")
        body_start = len_end + 1
        total = body_start + body_len + 7  # "10=xxx\x01"
        if len(buf) < total:
            return None
        trailer = bytes(buf[body_start + body_len:total])
        raw = bytes(buf[:body_start + body_len])
        del buf[:total]
        if not (trailer.startswith(b"10=") and trailer.endswith(b"\x01") and trailer[3:6].isdigit()):
            raise FixError("missing or misplaced CheckSum (BodyLength wrong?)")
        if int(trailer[3:6]) != sum(raw) % 256:
            raise FixError("CheckSum mismatch")
        fields = _parse_fields(raw[body_start:])
        tags = dict(fields)
        for req in (MSG_TYPE, SENDER, TARGET, SEQ):
            if req not in tags:
                raise FixError(f"required tag {req} missing")
        if not tags[SEQ].isdigit():
            raise FixError("MsgSeqNum not numeric")
        return FixMsg(fields)


def pretty(raw: bytes | FixMsg) -> str:
    s = repr(raw) if isinstance(raw, FixMsg) else raw.decode(errors="replace").replace(SOH, "|")
    return s
