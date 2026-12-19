# FeedGuard

**A market-data feed handler with A/B line arbitration, gap recovery and trading-operations monitoring, plus an exchange simulator to break it with.**

Exchanges publish market data as a sequenced stream over **UDP multicast**, usually on two redundant lines (A and B). UDP drops packets, network paths fail, and a feed handler that misses one message is trading on a wrong order book. FeedGuard implements the defences a production feed handler needs. It also exposes them the way a trading-operations team needs to see them: health checks, Prometheus metrics, alerts, runbooks and postmortems.

```mermaid
flowchart LR
    subgraph EX["exchange simulator"]
        G[order-flow generator<br/>seeded, N instruments] --> PUB[publisher]
        PUB -->|"FGP packets"| FA{{fault injection<br/>loss / burst / delay / down}}
        R[(retransmit window<br/>+ book snapshot)]
        CTL[control API :30200]
    end
    FA -- "UDP multicast line A" --> ARB
    FA -- "UDP multicast line B" --> ARB
    subgraph FH["feed handler"]
        ARB[A/B arbiter<br/>dedup + sequencing] --> BOOK[order book<br/>order-by-order + levels]
        ARB -- "gap: retransmit / snapshot" --> REC[recovery thread]
        HTTP["/metrics /health /book /events"]
    end
    REC <-- TCP --> R
    HTTP --> PROM[Prometheus + alert rules] --> GRAF[Grafana]
    HTTP --> TOP[feedguard top]
```

## What it does

| Problem in production | What FeedGuard does |
|---|---|
| A packet is lost on one line | **A/B arbitration**: the first copy of each sequence number from either line wins and the duplicate is dropped. Loss on one line costs nothing. |
| The same packet is lost on both lines | **Gap detection**: messages after the gap are buffered. It waits `gap_timeout` (3 ms) for the slower line, then asks the TCP recovery service for exactly the missing range, retrying with backoff. |
| The gap is older than the retransmit window | **Snapshot fallback**: on `TOO_OLD`, when retries run out or the reorder buffer overflows, it fetches a full book snapshot, resets, and replays the buffered tail. |
| The feed goes silent at the tail | **Heartbeats** carry the next sequence number, so a gap at the end of the stream is found even when no data is flowing. |
| A line goes dark | Per-line **staleness detection**. Health becomes `DEGRADED: running on a single line`, or `DOWN` with HTTP 503. |
| The book has silently gone wrong | **Integrity checks**: a message for an unknown order raises an error and triggers an automatic snapshot rebuild. `feedguard verify` compares an **order-level SHA-256 digest** with the exchange's book. |
| Recovery adding latency | Recovery requests run on their own thread with a persistent TCP connection, so the receive loop never blocks. |
| On call: "is it us or the network?" | Per-line packet, latency (sender timestamp to receive), A/B race share, duplicate, gap and recovery-time metrics, an event log, a terminal dashboard, and runbooks with exact Linux and network commands. |

## Quick start (Python ≥ 3.10, no dependencies)

```bash
python3 -m feedguard exchange &          # publishes 20k msg/s on 239.10.10.1:30001 (A) + 239.10.10.2:30002 (B)
python3 -m feedguard handler &           # joins both groups, builds the book, serves :9101
python3 -m feedguard top                 # live on-call view
```

Break it:

```bash
python3 -m feedguard chaos drop --line A --prob 0.2     # 20% loss on A: invisible, B covers it
python3 -m feedguard chaos down --line B                # B dark: DEGRADED, A's losses now need retransmits
python3 -m feedguard chaos gap --packets 50             # same 50 packets lost on BOTH lines -> TCP recovery
python3 -m feedguard chaos delay --line A --ms 20       # slow path: watch B win the A/B race
python3 -m feedguard chaos clear
python3 -m feedguard verify                             # handler book == exchange book?  -> MATCH
```

Kernel-level faults on a real NIC (root): `scripts/netem.sh loss eth1 5%`, `scripts/netem.sh block 239.10.10.2:30002`.

Monitoring stack: `docker compose up -d` gives Prometheus on :9090, with the [alert rules](monitoring/alerts.yml), and Grafana on :3000 with the [provisioned dashboard](monitoring/grafana/dashboards/feedguard.json).

## Game-day drills

`scripts/gameday.py` runs a scripted incident against a live exchange and handler pair, prints a timeline built from the handler's event log, and checks the books at the end. These are the results recorded on 2026-12-19 at 10,000 msg/s on loopback multicast:

| Drill | What happened | Measured |
|---|---|---|
| `line-b-outage` | 2% loss on A, then B down for 4.7 s | 48 gaps recovered by retransmit at about 1–6 ms each. Single-line state detected in 0.67 s. Books **MATCH**. [Postmortem](docs/postmortems/2026-12-19-line-b-outage.md) |
| `double-line-burst` | 3,886 messages lost on both lines, window of 500 | Retransmit refused, then a snapshot. Gap to correct book in **78 ms**. Books **MATCH**. [Postmortem](docs/postmortems/2026-12-19-double-line-burst.md) |
| `slow-line-a` | +20 ms on line A | B won **99.9%** of A/B races. No gaps. Books **MATCH**. |

## Testing

```bash
make unit     # protocol (incl. fuzzing), order book, arbiter (dedup, healing, retransmit, retries, snapshot, chunking)
make e2e      # real processes over multicast: loss on both lines, gap on both lines, line down, both down,
              # gap beyond the window -> snapshot, late joiner, Prometheus output. Every test ends with a book digest MATCH.
make drills
```

CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs the unit and end-to-end tests on Python 3.10 and 3.12, runs the drills, and validates the alert rules with `promtool`.

## The protocol

FGP is a small binary protocol defined here for illustration. It is not any venue's real format, but it has the same structure as real exchange feeds. A 24-byte packet header (magic, version, message count, channel, **sequence number of the first message**, **send timestamp in ns**) is followed by length-prefixed messages: `Add`, `Modify`, `Delete`, `Execute`. A packet with zero messages is a heartbeat whose sequence number is the next one to be sent. Recovery runs over TCP with `R`etransmit (seq, count) and `S`napshot requests. See [`feedguard/protocol.py`](feedguard/protocol.py).

## Layout

```
feedguard/
  protocol.py   binary packet/message codec
  arbiter.py    A/B arbitration + gap state machine (pure logic; time injected)
  book.py       order-by-order book, price levels, integrity checks, digest
  handler.py    sockets, recovery thread, health, Prometheus metrics, HTTP endpoints
  exchange.py   simulator: order flow, A/B publish, retransmit/snapshot server, fault injection
  harness.py    spins up an exchange + handler on random ports/groups
  __main__.py   CLI: exchange | handler | chaos | verify | top
monitoring/     Prometheus config + alert rules, Grafana dashboard, docker-compose
deploy/systemd/ unit files
docs/           runbooks (one per alert), postmortems
scripts/        gameday.py drills, netem.sh kernel-level faults
tests/          unit + end-to-end
```

## Limitations

- Written in Python for clarity. A production handler would use C++ or Rust with kernel bypass. Latency numbers here describe this setup only, not what is achievable.
- One channel per feed. Real venues shard instruments across many channels, each with its own sequence.
- A single handler instance. There is no hot standby or handover.
