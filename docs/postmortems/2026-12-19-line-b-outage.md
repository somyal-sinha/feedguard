# Postmortem: line B outage during line A packet loss (game-day drill)

**Date:** 2026-12-19 · **Type:** planned game-day drill (`scripts/gameday.py line-b-outage`) · **Severity:** SEV-3 (redundancy lost; no data loss)

## Summary
At 10,000 msg/s, line A was given 2% random packet loss. While both lines were up this had no visible effect, because line B carried every packet A lost. Line B was then taken down for 4.7 s. Without B, each packet lost on A became a real sequence gap. The handler detected and recovered **48 gaps through TCP retransmission, each in about 1–6 ms**. The book stayed correct throughout and the final digest matched the exchange at seq 73,233 (11,053 live orders).

## Timeline (T = drill start)
| Time | Event |
|---|---|
| T+0.50s | Line A: 2% random loss injected. No gaps: B covers every loss. |
| T+2.51s | **Line B down** (all packets dropped). |
| T+2.65s | First gap that B can no longer cover: `retransmit_request start=24248 count=13`, recovered in 5.3 ms. |
| T+3.18s | `line_stale line=B silent_for_s=0.671`. Health goes to **DEGRADED: running on a single line (A)**. |
| T+2.65–7.19s | 48 gaps recovered by retransmission, about 4.5 ms each. |
| T+7.19s | Line B restored. Health back to OK. Retransmissions stop (0 after restore). |
| T+7.62s | `feedguard verify`: **MATCH**. |

## Impact
- No data loss and no book errors.
- During the outage, about 1% of messages (those lost on A) reached the book roughly 5 ms late, because they waited for retransmission. A strategy using this book would have seen short stale periods.

## What went well
- The A/B arbiter hid 2% loss on a single line completely.
- Gap recovery was automatic and fast, with one request per gap and no retries.
- Health explained the situation in words ("running on a single line"), not just as a metric.

## What went poorly
- **Single-line detection took 0.67 s** (stale threshold 0.6 s plus the 100 ms check interval). Gaps caused by losing B started 140 ms after the outage, so impact began before the alert.
- In production this would raise two alerts, `FeedLineDown` and then `FeedRetransmitRateHigh`, with the same root cause.

## Action items
1. Add an Alertmanager inhibition rule so `FeedLineDown` suppresses `FeedRetransmitRateHigh` for the same instance.
2. Tune `--stale-after` per feed from the venue's heartbeat interval. 3× the heartbeat interval is a reasonable starting point.
3. Track retransmissions per hour as a capacity SLO for the venue's recovery service.
