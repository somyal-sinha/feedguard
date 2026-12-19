# FeedGuard

**A market-data feed handler and a FIX order-entry stack, built to be broken and fixed with real trading-operations tooling.**

FeedGuard models the two connections a trading system depends on and what goes wrong with them:

- **Market data**: a sequenced stream over **UDP multicast** on two redundant lines (A/B). Packets get lost, lines die, and a handler that misses one message is trading on a wrong book.
- **Order entry**: a **FIX 4.4** session to the exchange gateway. Connections drop, gateways hang, messages go missing, and an order manager that loses track of an order does not know its own position.

For each failure there is the defence a production system needs (arbitration, gap recovery, resend, kill switch) and the visibility an on-call engineer needs: health endpoints, Prometheus metrics, alert rules, runbooks, game-day drills and postmortems.

![feedguard top during a gateway hang](docs/img/top-hung-gateway.svg)

---

## Architecture

```mermaid
flowchart LR
    subgraph VENUE["Simulated venue"]
        direction TB
        GEN["order-flow generator<br/>seeded · 8 instruments"] --> PUB["market-data publisher<br/>FGP binary protocol"]
        PUB --> FI1{{"fault injection<br/>loss · burst · delay · line down"}}
        REC[("retransmit window<br/>+ book snapshot<br/>TCP :30100")]
        GW["order gateway · FIX 4.4 acceptor<br/>risk checks · throttle · acks/fills<br/>:30300"]
        FI2{{"fault injection<br/>drop · hang · lose msgs<br/>seq gap · reject storm · slow acks"}} -.-> GW
        CTL1["control API :30200"] -.-> FI1
        CTL2["control API :30400"] -.-> FI2
    end

    subgraph TRADER["Trading host"]
        direction TB
        subgraph FH["feed handler"]
            ARB["A/B arbiter<br/>dedup · sequencing · gap state machine"] --> BOOK["order book<br/>order-by-order + levels<br/>integrity checks · digest"]
            RTH["recovery thread<br/>retransmit → snapshot"]
            ARB -- "gap" --> RTH
        end
        subgraph OMS["order manager"]
            SES["FIX session<br/>heartbeats · TestRequest<br/>ResendRequest · PossDup · GapFill"]
            STRAT["quoting strategy<br/>40 live quotes · kill switch<br/>pause on ack stall"]
            STRAT --> SES
        end
        BOOK -- "/bbo + book_trusted" --> STRAT
    end

    FI1 == "UDP multicast · line A" ==> ARB
    FI1 == "UDP multicast · line B" ==> ARB
    RTH <-- TCP --> REC
    SES <-- "TCP · FIX" --> GW

    FH -- "/metrics /health /events" --> PROM["Prometheus<br/>17 alert rules"]
    OMS -- "/metrics /health /events" --> PROM
    PROM --> GRAF["Grafana<br/>20 panels"]
    FH --> TOP["feedguard top<br/>on-call screen"]
    OMS --> TOP
```

### Components

| Component | Process | What it does |
|---|---|---|
| **Exchange simulator** (`exchange.py`) | `feedguard exchange` | Generates order flow (add, modify, delete, execute) from a seeded RNG and publishes it in FGP packets on two multicast groups. Keeps a retransmit window and the full book for snapshot requests over TCP. Injects faults per line through an HTTP control API. |
| **Feed handler** (`handler.py`, `arbiter.py`, `book.py`) | `feedguard handler` | Joins both groups. The arbiter keeps the first copy of each sequence number, delivers strictly in order, and runs the gap state machine: wait for the other line → retransmit → retry → snapshot. A separate thread does recovery over a persistent TCP connection, so the receive loop never blocks. It rebuilds an order-by-order book and publishes `book_trusted`. |
| **Order gateway** (`gateway.py`) | `feedguard gateway` | FIX 4.4 acceptor. Sequence numbers persist across reconnects for the trading day. Checks symbol, side, quantity, price, duplicate ClOrdID and a per-session throttle. Sends acks, then partial or full fills, and handles cancels and cancel rejects. Injects session faults through an HTTP control API. |
| **Order manager** (`oms.py`, `session.py`, `fix.py`) | `feedguard oms` | FIX initiator. Keeps the session alive (heartbeat, TestRequest, timeout, reconnect with backoff, gap recovery with ResendRequest). Tracks every order to its final state and measures ack latency. Quotes off the feed handler's book, **pulls all quotes when market data is untrusted**, and **stops sending when the gateway stops acknowledging**. |
| **Ops tooling** | `feedguard top / chaos / gwchaos / verify / verify-orders` | Combined on-call screen, fault injection, and end-to-end verification: an order-level SHA-256 digest of the book against the exchange, and every order's status and filled quantity against the gateway. |

**Design choices worth noting**
- **Protocol logic contains no I/O.** `Arbiter` and `Session` take time as a parameter and return actions. Every edge case is unit-tested deterministically, and the same code runs in the live processes.
- **Recovery runs off the hot path.** Retransmit and snapshot requests run on their own thread. The receive loop only buffers and keeps reading both lines.
- **Fail safe, not fail silent.** A message for an unknown order is treated as proof that the book is wrong (`BookIntegrityError`) and triggers a rebuild. An untrusted book cancels all quotes. A gateway that stops acknowledging stops order flow.
- **Verification by digest.** Every test and drill ends by checking that the two sides agree exactly, for both the book and the orders, not only that nothing crashed.

---

## What it handles

**Market data**

| Failure | Defence | Measured in drills |
|---|---|---|
| Packet lost on one line | A/B arbitration: the first copy wins, the duplicate is dropped | invisible (no gap) |
| Packet lost on both lines | Wait 3 ms for the slower line, then a TCP retransmit of exactly the missing range | about 1–6 ms per gap |
| Gap older than the retransmit window | `TOO_OLD` → snapshot → replay buffered messages | 78 ms from gap to correct book |
| Silence at the tail of the stream | Heartbeats carry the next sequence number | detected without data flowing |
| A line goes dark | Staleness per line, health `DEGRADED: running on a single line` | 0.67 s to detect |
| A slow line | Per-line latency metrics, and the A/B race shifts | B won 99.9% of races at +20 ms on A |

**Order entry**

| Failure | Defence | Measured in drills |
|---|---|---|
| Gateway messages lost | Inbound sequence gap → ResendRequest → PossDup replay | 10 of 10 recovered, no disconnect |
| TCP reset | Reconnect with backoff, Logon with persistent sequence numbers, two-way resend | session back in 0.2 s, orders MATCH |
| Gateway hung (TCP up, silent) | TestRequest after 1.5× the heartbeat interval, timeout, reconnect. **Order flow pauses after 250 ms without acks** | timeout in 1.5 s. 10 messages queued instead of 60 |
| Market data untrusted | **Kill switch**: cancel all quotes, send nothing until the book is trusted | 39 quotes cancelled 0.80 s after the outage |
| Reject storm or throttle | Reject reason recorded as a metric label, health DEGRADED above 20% | alert `OrderRejectRateHigh` |

---

## Screenshots

All images are produced by [`scripts/capture.py`](scripts/capture.py), which runs the whole stack through a scripted incident timeline and records what the tools showed. Nothing is drawn by hand.

**Incident timeline**: metrics sampled every 100 ms across five injected incidents:

![incident timeline](docs/img/incident-timeline.svg)

| Steady state | Line B down, 3% loss on A |
|---|---|
| ![healthy](docs/img/top-healthy.svg) | ![line down](docs/img/top-line-down.svg) |

**Both lines down: the kill switch pulls every quote**

![kill switch](docs/img/top-kill-switch.svg)

Grafana: `docker compose up -d`, then open http://localhost:3000. The dashboard ([`feedguard.json`](monitoring/grafana/dashboards/feedguard.json), generated by [`scripts/make_dashboard.py`](scripts/make_dashboard.py)) has a market-data row and an order-entry row.

---

## Quick start (Python ≥ 3.10, no dependencies)

```bash
python3 -m feedguard exchange &      # market data on 239.10.10.1:30001 (A) + 239.10.10.2:30002 (B)
python3 -m feedguard handler &       # feed handler, metrics on :9101
python3 -m feedguard gateway &       # FIX gateway on :30300
python3 -m feedguard oms &           # order manager + quoting, metrics on :9102
python3 -m feedguard top             # on-call screen
```

Break things:

```bash
# market data
python3 -m feedguard chaos drop --line A --prob 0.2     # invisible: B covers it
python3 -m feedguard chaos down --line B                # single line: A's losses now need retransmits
python3 -m feedguard chaos gap --packets 50             # same packets lost on both lines
python3 -m feedguard chaos down --line A; python3 -m feedguard chaos down --line B   # kill switch
python3 -m feedguard chaos clear

# order entry
python3 -m feedguard gwchaos lose --n 10                # lost exec reports -> ResendRequest
python3 -m feedguard gwchaos drop                       # TCP reset -> reconnect + resend
python3 -m feedguard gwchaos silence --seconds 3        # hung gateway -> TestRequest -> timeout
python3 -m feedguard gwchaos rejects --rate 0.5         # reject storm
python3 -m feedguard gwchaos clear

# did anything get lost?
python3 -m feedguard verify          # book == exchange book
python3 -m feedguard verify-orders   # every order == gateway's view
```

Kernel-level faults on a real NIC (root): `scripts/netem.sh loss eth1 5%`, `scripts/netem.sh block 239.10.10.2:30002`.

---

## Operations

- **Alerts**: [`monitoring/alerts.yml`](monitoring/alerts.yml), 17 rules split into critical (trading on a wrong or stale view) and warning (redundancy lost or recovery working hard).
- **Runbooks**: [`docs/runbooks.md`](docs/runbooks.md), one per alert. Each covers impact, how to confirm (`tcpdump`, `ip maddr`, `netstat -su`, `ethtool -S`, `ss -ti`), what to do, and when to escalate.
- **Postmortems**, from the drills:
  - [Line B outage during line A loss](docs/postmortems/2026-12-19-line-b-outage.md)
  - [Same packets lost on both lines, beyond the retransmit window](docs/postmortems/2026-12-19-double-line-burst.md)
  - [Market-data kill switch and hung gateway](docs/postmortems/2026-12-19-feed-kill-switch-and-hung-gateway.md): the drill found a real bug, where orders queued into a hung session were replayed on reconnect. Fixed by pausing order flow when acks stall.
- **Deployment**: systemd units in [`deploy/systemd`](deploy/systemd).

```bash
make drills    # six scripted incidents, each ending with book + order verification
make capture   # regenerate the screenshots
```

---

## Testing

| Suite | What it covers |
|---|---|
| `tests/test_protocol_book_arbiter.py` | FGP codec including fuzzing, book integrity, arbiter: dedup, healing by the other line, retransmit, retries leading to snapshot, chunked large gaps, 20% random loss with in-order delivery checked |
| `tests/test_fix_session.py` | FIX codec (checksum, byte-by-byte stream parsing), logon, heartbeat, TestRequest and timeout, resend with PossDup, GapFill of admin messages, messages queued while disconnected and recovered after logon, MsgSeqNum too low, duplicate handling |
| `tests/test_end_to_end.py` | Real processes over multicast: loss on both lines, gap on both lines, line down, both down, gap beyond window leading to snapshot, late joiner, Prometheus output |
| `tests/test_orders_end_to_end.py` | Exchange + handler + gateway + OMS: steady state, lost messages, sequence gap, TCP drop, hung gateway, reject storm, feed outage kill switch |

```bash
make test      # 39 tests; every end-to-end test ends with a digest MATCH
```

CI runs all of it on Python 3.10 and 3.12, runs four drills, checks the alert rules with `promtool`, and checks that the dashboard JSON matches its generator.

---

## Protocols

- **FGP** (market data) is a small binary protocol defined here for illustration. It has the same structure as real exchange feeds: a 24-byte header with the sequence number of the first message and a send timestamp in ns, followed by length-prefixed Add/Modify/Delete/Execute messages. An empty packet is a heartbeat. Recovery is TCP `R`etransmit(seq, count) and `S`napshot. See [`protocol.py`](feedguard/protocol.py).
- **FIX 4.4** (order entry): standard tag=value messages with BodyLength and CheckSum: Logon, Heartbeat, TestRequest, ResendRequest, SequenceReset-GapFill, Reject, Logout, NewOrderSingle, OrderCancelRequest, ExecutionReport, OrderCancelReject. See [`fix.py`](feedguard/fix.py) and [`session.py`](feedguard/session.py).

## Layout

```
feedguard/
  protocol.py  arbiter.py  book.py  handler.py  exchange.py     market data
  fix.py  session.py  gateway.py  oms.py                        order entry
  metrics.py  net.py  harness.py  __main__.py                   shared, CLI
monitoring/    Prometheus config + alerts, Grafana dashboard + provisioning
docs/          runbooks, postmortems, img/ (generated screenshots)
scripts/       gameday.py, capture.py, make_dashboard.py, netem.sh
deploy/        systemd units
tests/         unit + end-to-end
```

## Limitations

- Written in Python for clarity. A production feed handler would use C++ or Rust with kernel bypass. Latencies here describe this setup on loopback only.
- One market-data channel. Real venues shard instruments across many channels, each with its own sequence.
- A single handler and a single OMS. There is no hot standby. The strategy exists to generate realistic order flow, not to make money.
