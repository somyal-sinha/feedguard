# Postmortem: same packets lost on both lines, beyond the retransmit window (game-day drill)

**Date:** 2026-12-19 · **Type:** planned game-day drill (`scripts/gameday.py double-line-burst`) · **Severity:** SEV-2 (stale book for about 0.5 s; order-level history lost for the gap)

## Summary
An upstream fault dropped the same 300 packets (3,886 messages) on **both** lines. The retransmit service only holds the last 500 messages, so the gap could not be retransmitted. The handler got `retransmit_unavailable`, asked for a book snapshot, and resumed. The total time from gap detection to a correct book was **78 ms**. The final digest matched the exchange at seq 20,898.

## Timeline (T = drill start)
| Time | Event |
|---|---|
| T+1.51s | Upstream outage starts. 300 consecutive packets are lost on lines A and B. |
| T+1.51–1.89s | **Nothing arrives on either line, so nothing alerts.** The silence (0.38 s) is shorter than the stale threshold (0.6 s). |
| T+1.89s | First packet after the outage. Gap detected: 3,825 messages missing. `retransmit_request start=12870 count=3825`. |
| T+1.89s | `retransmit_unavailable first_available=16256`: the gap is older than the window. `snapshot_requested`. |
| T+1.97s | `snapshot_received last_seq=16755 orders=2465`. `snapshot_applied skipped_msgs=3886`. Buffered messages after 16,755 are replayed. |
| T+2.01s | Health back to OK, 0 messages missing. |
| T+2.36s | `feedguard verify`: **MATCH**. |

## Impact
- The book was stale from T+1.51 to T+1.97s, about 0.46 s, made up of 0.38 s of silence and 78 ms of recovery.
- The book state is correct, but the 3,886 individual messages (including trades) in the gap were never seen. Anything that counts trades or volume from the feed under-counts that window.

## Root cause
Losing the same packets on both lines means the fault is upstream of both paths, at the publisher or a shared network segment. The recovery window was sized at 500 messages, which is 50 ms of traffic at 10k msg/s. That is far too small.

## What went poorly
- **The outage could not be seen while it was happening.** The publisher was still "sending" (into the void), so it sent no heartbeats. Line staleness, based on any packet, did not trigger within 0.38 s.
- Snapshot recovery throws away trade-by-trade history silently. Downstream consumers are not told.

## Action items
1. Size the retransmit window by time, not message count: at least 30 s at peak rate.
2. Add a "no *data* for N ms during market hours" detector, separate from heartbeat staleness, configured per venue session.
3. Publish a `snapshot_applied` notification to downstream consumers (volume and VWAP calculations) so they can mark the window as incomplete.
4. Keep `FeedSnapshotRecovery` at warning, but page if it fires more than once an hour.

## Related drill: slow line A
`scripts/gameday.py slow-line-a` added 20 ms of latency to line A. Within seconds, **line B won 99.9% of the A/B races** (A p99 ≤ 25 ms, B p99 ≤ 1 ms). There were no gaps and no impact, and the books matched. The slow path is completely hidden by arbitration, which is why `FeedLineLatencyHigh` is an alert on its own: the only symptom is the per-line latency metric.
