# Postmortem: market-data kill switch and a hung order gateway (game-day drills)

**Date:** 2026-12-19 · **Type:** planned drills (`scripts/gameday.py feed-kill-switch`, `scripts/gameday.py hung-gateway`) · **Severity:** SEV-2

These two drills test the order path: what the trading client does when the information it trades on, or the venue it trades with, stops being reliable.

---

## Drill 1: both market-data lines go dark while quoting

### Summary
The OMS was quoting 40 orders across 8 instruments, priced from the FeedGuard book. Both multicast lines were cut. The handler marked the book untrusted, and **the OMS cancelled all 39 resting quotes 0.80 s after the outage began**. It sent no new orders until the book was trusted again. Quoting resumed by itself after recovery. Feed and order verification both returned MATCH (209 orders).

### Timeline
| Time | Event |
|---|---|
| T+2.97s | Lines A and B down. |
| T+2.97–3.57s | Silence is shorter than the stale threshold (0.6 s). The book looks fine but is aging. |
| T+3.77s | Handler: both lines stale, `book_trusted=false`. OMS: **`quotes_pulled reason="no line is receiving data" cancelling=39`**. |
| T+3.79s | Every cancel acknowledged. `open_orders=0`. |
| T+5.29s | Lines restored. The handler catches up on the outage (tens of thousands of messages) through TCP retransmission. |
| T+6.22s | Book trusted again. `quotes_resumed`. |

### What went well
- Market-data trouble became the right trading action, cancelling everything, with no human involved.
- The kill switch did not resume quoting at the first packet after the outage. It waited until retransmission had actually closed the gap.

### What went poorly
- **For 0.8 s our quotes were priced off a frozen book.** That time is the 0.6 s stale threshold, plus the 0.1 s staleness check, plus the 0.2 s OMS polling interval. In a fast market, 0.8 s of stale quotes is a real loss.

### Action items
1. Push the trust signal instead of polling it, so the 0.2 s poll interval disappears.
2. Base staleness on venue heartbeats (for example 3× the heartbeat interval) and set it per feed.
3. Use exchange-side protection as a backstop: mass-cancel or cancel-on-disconnect, where the venue supports it.

---

## Drill 2: order gateway hangs (TCP up, nothing comes back)

### Summary
The gateway stopped responding for 3 s without closing TCP. This is the worst kind of failure, because nothing looks broken at the socket level. The FIX session detected it through its heartbeat logic. It sent a TestRequest after 0.75 s of silence and declared a heartbeat timeout at 1.5 s. Then it reconnected, logged on again, and recovered every message through ResendRequest. Order verification: MATCH.

The first runs of this drill found a **real bug**. The quoting strategy kept sending new orders and cancels into the silent session until the heartbeat timeout fired. All of them were queued and **replayed on reconnect: 60 messages in the first run** (40 after a separate fix to the order cap). Replaying stale cancels and orders seconds late can leave a strategy in a position it never chose.

**Fix (in this repo):** the OMS now stops sending as soon as any request (a new order *or* a cancel) has waited more than `ack_stall_ms` (250 ms) for an answer. It resumes after the session recovers.

### Timeline (after the fix)
| Time | Event |
|---|---|
| T+3.04s | Gateway hangs. |
| T+3.30s | **`order_flow_paused oldest_unacked_ms=251 pending_acks=10`**: the OMS stops sending, 0.26 s in. |
| T+3.78s | `test_request_sent silent_s=0.752` (1.5 × the 0.5 s heartbeat interval). |
| T+4.53s | `heartbeat_timeout silent_s=1.502`. Session DOWN. Alert `OrderSessionDown`. |
| T+4.73s | Reconnects. The TCP connection succeeds but the Logon gets no answer, because the gateway is still hung. |
| T+6.04s | Gateway recovers. |
| T+6.73s | `no Logon reply within 2.0s` (from the attempt made while still hung). Reconnects. |
| T+7.14s | Logged on. Gateway's ResendRequest served: **10 messages** (was 60). `order_flow_resumed`. |
| T+9.21s | `verify-orders`: **MATCH**. |

### Impact
- About 4.1 s with no ability to send or cancel orders. 40 quotes were left resting at the exchange in an unknown state.
- Recovery took 1.1 s longer than necessary after the gateway came back, because the logon attempt made during the hang had to time out first.

### Action items
1. ✅ Stop sending when acknowledgements stall (done: `ack_stall_ms`, metric `feedguard_oms_order_flow_paused`).
2. Shorten the logon timeout, or retry the logon on the same connection, so recovery tracks the gateway's actual recovery.
3. Ask the venue for cancel-on-disconnect, so quotes left behind by a dead session are removed on their side.
4. Alert on `OrdersUnacknowledged` at 1 s. It fires before the heartbeat timeout does.
