"""FGP — the FeedGuard market-data protocol (an illustrative, exchange-agnostic format).

Multicast packet (little-endian)::

    +--------+---------+-----------+---------+----------+-----------+-----------+
    | magic  | version | msg_count | channel | reserved | seq       | send_ts   |
    | u16    | u8      | u8        | u16     | u16      | u64       | u64 (ns)  |
    +--------+---------+-----------+---------+----------+-----------+-----------+
    followed by msg_count messages:  u16 length | u8 type | body

``seq`` is the sequence number of the first message in the packet; message i
has seq + i. A packet with msg_count == 0 is a heartbeat and ``seq`` is the
next sequence number the publisher will use, so a receiver can detect a gap
at the tail of the stream even when no data is flowing.

Message types::

    'A' add      order_id u64, instrument u32, side u8 ('B'/'S'), price i64 (ticks), qty u32
    'M' modify   order_id u64, price i64, qty u32
    'X' delete   order_id u64
    'E' execute  order_id u64, qty u32, trade_id u64

Recovery (TCP) request: u8 kind | u64 seq | u32 count
    kind 'R' retransmit -> u8 status | u64 first_available | u32 n | n * message
    kind 'S' snapshot   -> u8 status | u64 last_seq        | u32 n | n * add-message
status: 0 OK, 1 too old (not in the retransmit window), 2 not yet published.
"""
from __future__ import annotations

import struct
from typing import NamedTuple, Union

MAGIC = 0x4746  # "FG"
VERSION = 1
MAX_PACKET = 1400  # stay under a typical 1500-byte MTU

HEADER = struct.Struct("<HBBHHQQ")
MSG_HDR = struct.Struct("<HB")
ADD = struct.Struct("<QIcqI")
MODIFY = struct.Struct("<QqI")
DELETE = struct.Struct("<Q")
EXECUTE = struct.Struct("<QIQ")

REQ = struct.Struct("<BQI")
RESP = struct.Struct("<BQI")
STATUS_OK, STATUS_TOO_OLD, STATUS_FUTURE = 0, 1, 2


class Add(NamedTuple):
    order_id: int
    instrument: int
    side: str  # "B" or "S"
    price: int
    qty: int


class Modify(NamedTuple):
    order_id: int
    price: int
    qty: int


class Delete(NamedTuple):
    order_id: int


class Execute(NamedTuple):
    order_id: int
    qty: int
    trade_id: int


Message = Union[Add, Modify, Delete, Execute]


class ProtocolError(ValueError):
    pass


def encode_message(m: Message) -> bytes:
    if isinstance(m, Add):
        body = b"A" + ADD.pack(m.order_id, m.instrument, m.side.encode(), m.price, m.qty)
    elif isinstance(m, Modify):
        body = b"M" + MODIFY.pack(m.order_id, m.price, m.qty)
    elif isinstance(m, Delete):
        body = b"X" + DELETE.pack(m.order_id)
    elif isinstance(m, Execute):
        body = b"E" + EXECUTE.pack(m.order_id, m.qty, m.trade_id)
    else:
        raise TypeError(f"not a message: {m!r}")
    return struct.pack("<H", len(body) + 2) + body


def decode_message(buf: bytes | memoryview, off: int = 0) -> tuple[Message, int]:
    """Decodes one message at ``off``; returns (message, next offset)."""
    if len(buf) - off < MSG_HDR.size:
        raise ProtocolError("truncated message header")
    length, kind = MSG_HDR.unpack_from(buf, off)
    end = off + length
    if length < MSG_HDR.size or end > len(buf):
        raise ProtocolError(f"bad message length {length}")
    body = off + MSG_HDR.size
    try:
        if kind == 0x41 and length == 3 + ADD.size:
            oid, ins, side, px, qty = ADD.unpack_from(buf, body)
            if side not in (b"B", b"S"):
                raise ProtocolError(f"bad side {side!r}")
            return Add(oid, ins, side.decode(), px, qty), end
        if kind == 0x4D and length == 3 + MODIFY.size:
            return Modify(*MODIFY.unpack_from(buf, body)), end
        if kind == 0x58 and length == 3 + DELETE.size:
            return Delete(*DELETE.unpack_from(buf, body)), end
        if kind == 0x45 and length == 3 + EXECUTE.size:
            return Execute(*EXECUTE.unpack_from(buf, body)), end
    except struct.error as e:  # pragma: no cover - lengths are checked above
        raise ProtocolError(str(e)) from e
    raise ProtocolError(f"unknown message type {kind:#x} / length {length}")


def encode_packet(seq: int, encoded_msgs: list[bytes], send_ts: int, channel: int = 1) -> bytes:
    return HEADER.pack(MAGIC, VERSION, len(encoded_msgs), channel, 0, seq, send_ts) + b"".join(encoded_msgs)


class Packet(NamedTuple):
    channel: int
    seq: int
    send_ts: int
    msgs: list

    @property
    def is_heartbeat(self) -> bool:
        return not self.msgs


def decode_packet(buf: bytes) -> Packet:
    if len(buf) < HEADER.size:
        raise ProtocolError("packet shorter than header")
    magic, version, count, channel, _, seq, ts = HEADER.unpack_from(buf, 0)
    if magic != MAGIC or version != VERSION:
        raise ProtocolError(f"bad magic/version {magic:#x}/{version}")
    off = HEADER.size
    msgs = []
    for _ in range(count):
        m, off = decode_message(buf, off)
        msgs.append(m)
    if off != len(buf):
        raise ProtocolError("trailing bytes after last message")
    return Packet(channel, seq, ts, msgs)


def read_messages(data: bytes, n: int) -> list[Message]:
    off, out = 0, []
    for _ in range(n):
        m, off = decode_message(data, off)
        out.append(m)
    if off != len(data):
        raise ProtocolError("trailing bytes in recovery response")
    return out
