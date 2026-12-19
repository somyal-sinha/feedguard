"""A/B line arbitration and gap management, with no I/O so it is fully unit-testable.

Exchanges publish the same sequenced stream on two independent multicast
lines (A and B). The arbiter:

* takes whichever copy of each sequence number arrives first and drops the
  other one, so a loss on one line is invisible as long as the other line
  delivered the message;
* delivers messages strictly in sequence order, buffering anything that
  arrives after a hole;
* when the next expected message is missing on *both* lines, waits
  ``gap_timeout`` (the other line is often only microseconds behind), then
  asks the recovery (retransmit) service for the missing range, retrying
  ``max_retries`` times;
* falls back to a full book snapshot if the range is no longer retransmittable,
  retries are exhausted, or the reorder buffer grows past ``max_pending``.

Time is passed in explicitly, so tests can drive it deterministically.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable


@dataclass
class ArbiterStats:
    delivered: int = 0
    first_by_line: dict = field(default_factory=dict)  # which line won the race, per message
    dups_by_line: dict = field(default_factory=dict)
    gaps_detected: int = 0
    gaps_healed_by_other_line: int = 0  # hole closed before we had to ask for a retransmit
    gaps_recovered: int = 0  # hole closed by retransmission / snapshot
    retransmit_requests: int = 0
    retransmitted_msgs: int = 0
    snapshot_requests: int = 0
    snapshots_applied: int = 0
    recovery_seconds: list = field(default_factory=list)  # gap open -> closed, for recovered gaps


Request = tuple  # ("R", start, count) or ("S",)
EventFn = Callable[..., None]


class Arbiter:
    def __init__(
        self,
        next_seq: int = 1,
        gap_timeout: float = 0.003,
        retry_timeout: float = 0.25,
        max_retries: int = 3,
        max_pending: int = 200_000,
        max_request: int = 5_000,
        on_event: EventFn | None = None,
    ) -> None:
        self.next_seq = next_seq
        self.gap_timeout = gap_timeout
        self.retry_timeout = retry_timeout
        self.max_retries = max_retries
        self.max_pending = max_pending
        self.max_request = max_request
        self.on_event = on_event or (lambda *a, **k: None)

        self.pending: dict[int, object] = {}
        self.high_water = next_seq  # one past the highest sequence known to exist
        self.stats = ArbiterStats()

        # Current gap episode.
        self.gap_open_at: float | None = None
        self.gap_start = 0
        self.gap_end = 0
        self.gap_requested = False
        self.next_request_at = 0.0
        self.attempts = 0

        self.want_snapshot = False
        self.snapshot_in_flight_at: float | None = None

    # ------------------------------------------------------------------ input

    def on_packet(self, line: str, seq: int, msgs: list, now: float) -> list[tuple[int, object]]:
        st = self.stats
        for i, m in enumerate(msgs):
            s = seq + i
            if s < self.next_seq or s in self.pending:
                st.dups_by_line[line] = st.dups_by_line.get(line, 0) + 1
                continue
            st.first_by_line[line] = st.first_by_line.get(line, 0) + 1
            self.pending[s] = m
        if seq + len(msgs) > self.high_water:
            self.high_water = seq + len(msgs)
        return self._drain(now)

    def on_heartbeat(self, line: str, next_seq: int, now: float) -> list[tuple[int, object]]:
        """A heartbeat announces the publisher's next seq; anything below it that we lack is a gap."""
        if next_seq > self.high_water:
            self.high_water = next_seq
        return self._drain(now)

    def on_retransmit(self, start: int, msgs: list, now: float) -> list[tuple[int, object]]:
        before = self.next_seq
        for i, m in enumerate(msgs):
            s = start + i
            if s >= self.next_seq and s not in self.pending:
                self.pending[s] = m
                self.stats.retransmitted_msgs += 1
        out = self._drain(now)
        if self.next_seq > before:
            self.attempts = 0
            self.next_request_at = now  # progress: ask for the rest of a large gap immediately
        return out

    def on_too_old(self, first_available: int, now: float) -> None:
        self.on_event("retransmit_unavailable", next_seq=self.next_seq, first_available=first_available)
        self.want_snapshot = True

    def on_snapshot(self, last_seq: int, now: float) -> list[tuple[int, object]]:
        """Caller has already reset its book to the snapshot at last_seq."""
        for s in [s for s in self.pending if s <= last_seq]:
            del self.pending[s]
        skipped = max(0, last_seq + 1 - self.next_seq)
        self.next_seq = max(self.next_seq, last_seq + 1)
        self.high_water = max(self.high_water, self.next_seq)
        self.want_snapshot = False
        self.snapshot_in_flight_at = None
        self.stats.snapshots_applied += 1
        self.on_event("snapshot_applied", last_seq=last_seq, skipped_msgs=skipped)
        return self._drain(now)

    def on_request_failed(self, now: float) -> None:
        """Recovery service unreachable: retry later."""
        self.snapshot_in_flight_at = None
        self.next_request_at = now + self.retry_timeout

    # ------------------------------------------------------------------ output

    def due_requests(self, now: float) -> list[Request]:
        if len(self.pending) > self.max_pending and not self.want_snapshot:
            self.on_event("reorder_buffer_overflow", pending=len(self.pending))
            self.want_snapshot = True
        if self.want_snapshot:
            if self.snapshot_in_flight_at is None or now - self.snapshot_in_flight_at > 4 * self.retry_timeout:
                self.snapshot_in_flight_at = now
                self.stats.snapshot_requests += 1
                self.gap_requested = True
                return [("S",)]
            return []
        if self.gap_open_at is None or now < self.next_request_at:
            return []
        if self.attempts >= self.max_retries:
            self.on_event("retransmit_retries_exhausted", next_seq=self.next_seq, attempts=self.attempts)
            self.want_snapshot = True
            return self.due_requests(now)
        end = (min(self.pending) if self.pending else self.high_water) - 1
        count = min(end - self.next_seq + 1, self.max_request)
        self.attempts += 1
        self.gap_requested = True
        self.next_request_at = now + self.retry_timeout
        self.stats.retransmit_requests += 1
        self.on_event("retransmit_request", start=self.next_seq, count=count, attempt=self.attempts)
        return [("R", self.next_seq, count)]

    @property
    def in_gap(self) -> bool:
        return self.gap_open_at is not None

    @property
    def missing(self) -> int:
        """Sequence numbers known to exist but not yet received."""
        return max(0, self.high_water - self.next_seq - len(self.pending))

    # ------------------------------------------------------------------ internals

    def _drain(self, now: float) -> list[tuple[int, object]]:
        out = []
        pending, s = self.pending, self.next_seq
        while s in pending:
            out.append((s, pending.pop(s)))
            s += 1
        self.next_seq = s
        self.stats.delivered += len(out)
        self._update_gap(now)
        return out

    def _update_gap(self, now: float) -> None:
        if self.gap_open_at is not None and self.next_seq > self.gap_end:
            dur = now - self.gap_open_at
            if self.gap_requested:
                self.stats.gaps_recovered += 1
                self.stats.recovery_seconds.append(dur)
                self.on_event("gap_recovered", start=self.gap_start, end=self.gap_end, ms=round(dur * 1e3, 3))
            else:
                self.stats.gaps_healed_by_other_line += 1
            self.gap_open_at = None
        if self.gap_open_at is None and self.high_water > self.next_seq:
            self.gap_open_at = now
            self.gap_start = self.next_seq
            self.gap_end = (min(self.pending) if self.pending else self.high_water) - 1
            self.gap_requested = False
            self.attempts = 0
            self.next_request_at = now + self.gap_timeout
            self.stats.gaps_detected += 1
