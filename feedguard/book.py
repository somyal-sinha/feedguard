"""Order book rebuilt from the feed.

Keeps every live order (order-by-order) plus aggregated price levels. Any
message that references an unknown order is an integrity error: on a correct
feed it can only happen if a message was lost or applied out of order, so the
book raises instead of guessing.
"""
from __future__ import annotations

import hashlib
from collections import defaultdict

from .protocol import Add, Delete, Execute, Message, Modify


class BookIntegrityError(RuntimeError):
    pass


class Book:
    def __init__(self) -> None:
        self.orders: dict[int, list] = {}  # order_id -> [instrument, side, price, qty]
        self.levels: dict[int, dict[str, dict[int, int]]] = defaultdict(lambda: {"B": {}, "S": {}})
        self.trades = 0
        self.traded_qty = 0

    def _level_add(self, ins: int, side: str, price: int, qty: int) -> None:
        lv = self.levels[ins][side]
        new = lv.get(price, 0) + qty
        if new:
            lv[price] = new
        else:
            del lv[price]

    def apply(self, m: Message) -> None:
        if isinstance(m, Add):
            if m.order_id in self.orders:
                raise BookIntegrityError(f"duplicate add for order {m.order_id}")
            self.orders[m.order_id] = [m.instrument, m.side, m.price, m.qty]
            self._level_add(m.instrument, m.side, m.price, m.qty)
            return
        o = self.orders.get(m.order_id)
        if o is None:
            raise BookIntegrityError(f"{type(m).__name__} for unknown order {m.order_id}")
        ins, side, price, qty = o
        if isinstance(m, Delete):
            self._level_add(ins, side, price, -qty)
            del self.orders[m.order_id]
        elif isinstance(m, Modify):
            self._level_add(ins, side, price, -qty)
            o[2], o[3] = m.price, m.qty
            self._level_add(ins, side, m.price, m.qty)
        elif isinstance(m, Execute):
            if m.qty > qty:
                raise BookIntegrityError(f"execute {m.qty} > resting {qty} on order {m.order_id}")
            self._level_add(ins, side, price, -m.qty)
            self.trades += 1
            self.traded_qty += m.qty
            if m.qty == qty:
                del self.orders[m.order_id]
            else:
                o[3] = qty - m.qty

    def reset(self, adds: list[Add]) -> None:
        self.orders.clear()
        self.levels.clear()
        for a in adds:
            self.apply(a)

    def bbo(self, ins: int) -> tuple[tuple[int, int] | None, tuple[int, int] | None]:
        lv = self.levels.get(ins)
        if not lv:
            return None, None
        bid = max(lv["B"]) if lv["B"] else None
        ask = min(lv["S"]) if lv["S"] else None
        return ((bid, lv["B"][bid]) if bid is not None else None, (ask, lv["S"][ask]) if ask is not None else None)

    def depth(self, ins: int, n: int = 5) -> dict:
        lv = self.levels.get(ins, {"B": {}, "S": {}})
        return {
            "bids": sorted(lv["B"].items(), reverse=True)[:n],
            "asks": sorted(lv["S"].items())[:n],
        }

    def digest(self) -> str:
        """Order-level fingerprint, identical on publisher and receiver iff the books match."""
        h = hashlib.sha256()
        for oid in sorted(self.orders):
            ins, side, price, qty = self.orders[oid]
            h.update(f"{oid},{ins},{side},{price},{qty};".encode())
        return h.hexdigest()

    def snapshot(self) -> list[Add]:
        return [Add(oid, o[0], o[1], o[2], o[3]) for oid, o in sorted(self.orders.items())]
