# FeedGuard runbooks

One section per alert in `monitoring/alerts.yml`. Every section answers the same four questions:
**what is the trading impact**, **how do I confirm it**, **what do I do now**, **when do I escalate**.

Quick commands used throughout:

```bash
python3 -m feedguard top                       # live on-call view
curl -s localhost:9101/health | jq             # OK / DEGRADED / DOWN + reasons
curl -s localhost:9101/events?n=30 | jq        # recent gap / recovery / line events
python3 -m feedguard verify                    # handler book == exchange book? (pauses the sim briefly)
journalctl -u feedguard-handler -f             # handler log
```

---

## FeedHandlerDown
**Impact:** critical. No book and no monitoring for this feed. Strategies that consume it must be considered blind.
**Confirm:** `systemctl status feedguard-handler`; `ss -ltnp | grep 9101`; last lines of `journalctl -u feedguard-handler`.
**Act:**
1. Tell trading that the feed is blind, so the desk can pull quotes on dependent strategies.
2. If the process crashed, check the log tail for a traceback, then `systemctl restart feedguard-handler`. On start it joins late and catches up through retransmission or a snapshot. Watch `/events` for `snapshot_applied`.
3. If the process is running but not answering, check whether it is stuck: `top -H -p <pid>`, `py-spy dump --pid <pid>` if available.
**Escalate:** to the feed-handler developers if it crashes again after a restart.

## FeedDown
**Impact:** critical. Neither line is delivering packets, so the book is frozen at its last state.
**Confirm:** `/health` shows both lines `up: false`. Next, find out whether packets reach the host at all:
```bash
sudo tcpdump -ni <iface> -c 20 'udp and (dst 239.10.10.1 or dst 239.10.10.2)'
ip maddr show dev <iface>          # are we joined to the groups?
netstat -gn                        # IGMP memberships
cat /proc/net/igmp
```
**Act:**
- If packets arrive but the handler sees nothing: the handler is not joined (wrong `--iface`), a local firewall rule exists (`iptables -S INPUT`), or rp_filter is dropping them (`sysctl net.ipv4.conf.<iface>.rp_filter`).
- If no packets arrive: the problem is upstream (exchange, switch or IGMP querier). Check whether the exchange has published a status or market halt, then open a ticket with networking or the venue, quoting group, port and time of the last packet (`line_last_packet_age_seconds`).
- Outside market hours this may be expected. Check the session calendar before paging.
**Escalate:** right away to networking plus the venue's support desk. Notify trading.

## FeedLineDown
**Impact:** warning. Trading continues on the other line, but any loss on that line now becomes a gap that needs retransmission. Expect `FeedRetransmitRateHigh` next.
**Confirm:** `/health` reports `running on a single line (X)`. Run `tcpdump` on that group only.
**Act:** same diagnosis as FeedDown, for one group. Common causes: one switch path or port down, IGMP membership expired on one VLAN, or the venue failed over one line.
In the 2026-12-19 drill ([postmortem](postmortems/2026-12-19-line-b-outage.md)), losing line B turned 2% loss on line A into 48 retransmissions in 4.7 s. There was no data loss and each recovery took about 5 ms.
**Escalate:** to networking if the line is not back within 5 minutes. Trading need not be told unless the other line also degrades.

## FeedGapStuck
**Impact:** critical. Messages after the gap are held back, so the book is stale while this alert fires.
**Confirm:** `/health` shows `gap open for Ns at seq S`. `/events` shows `retransmit_request` and its attempts.
**Act:**
1. Is the recovery service reachable? `nc -vz <recovery-host> <port>`; look for `recovery_request_failed` in `/events`.
2. If retransmission keeps failing, the handler falls back to a snapshot by itself after `max_retries`. Confirm `snapshot_requested` appears.
3. If no snapshot is possible either, restart the handler. It rejoins and resyncs.
**Escalate:** to the venue's recovery support if their retransmit or snapshot service is down. Notify trading that the book is stale.

## FeedBookIntegrityError
**Impact:** critical. A message referred to an order the book does not have, which means the book was wrong. The handler drops the book and rebuilds it from a snapshot automatically.
**Confirm:** `/events` shows `book_integrity_error` with the sequence number and order ID.
**Act:** check that `snapshot_applied` followed. Run `python3 -m feedguard verify` in test environments. Keep the handler log and a pcap of the period for the developers, because this points to a bug or an undetected loss.
**Escalate:** always, to the developers. Notify trading if it recurs.

## FeedSnapshotRecovery
**Impact:** warning. A gap was larger than the retransmit window, so the book was rebuilt from a snapshot. Order-level history (individual trades) for the skipped range is gone. The book state is correct.
**Act:** find out why the gap was so large: an upstream outage on both lines, a handler stall (check CPU and GC), or a late join. If it came from handler stalls, look at host load and the socket buffers (`netstat -su | grep -i 'receive buffer errors'`).
See the [double-line burst postmortem](postmortems/2026-12-19-double-line-burst.md).

## FeedRetransmitRateHigh
**Impact:** warning. Packets are being lost on both lines often enough to need recovery several times a second.
**Confirm and act:**
```bash
netstat -su | grep -Ei 'receive buffer errors|packet receive errors'   # kernel drops on our side?
ethtool -S <iface> | grep -Ei 'drop|miss|fifo'                         # NIC ring overruns?
sysctl net.core.rmem_max                                               # can SO_RCVBUF (8 MiB) actually be granted?
```
- If counters are rising on our host, the problem is local. Raise `net.core.rmem_max`, increase the NIC rings (`ethtool -G`), pin the handler to a CPU away from interrupts, or check whether the host is overloaded.
- If our host is clean, the loss is upstream. Find out whether it affects both lines or one (the `line_first_msgs_total` split) and raise it with networking.

## FeedRecoveryFailing
**Impact:** warning. Gaps cannot be filled until the service returns. Nothing is affected if no gaps occur in the meantime.
**Act:** `nc -vz` the recovery endpoint, check routing to it (`ip route get <host>`), check firewall rules, and check the venue's status page.

## FeedLineLatencyHigh
**Impact:** warning. One path is slow. A/B arbitration hides this, because the faster line wins the race, but redundancy is weaker.
**Confirm:** in Grafana, compare `line_latency_us` and the "A/B race" panel between lines. In the [slow line A drill](postmortems/2026-12-19-double-line-burst.md#related-drill-slow-line-a), line B won 99.9% of messages within seconds.
**Act:** run `mtr` or `traceroute` towards the source, check for congestion on the slow path's interfaces, and check clock sync (`chronyc tracking`), because latency is measured from the sender's timestamp.

## FeedLineDecodeErrors
**Impact:** warning. Packets that are not valid feed packets are arriving on a feed group.
**Act:** capture them (`tcpdump -X`). Usual causes: a protocol version bump at the venue (check release notes and the handler version), or another application publishing to the same group and port.

---

# Order entry (FIX session) runbooks

Quick commands:

```bash
python3 -m feedguard top                          # feed + order session on one screen
curl -s localhost:9102/health | jq                # OMS health and reasons
curl -s localhost:9102/events?n=30 | jq           # session events: gaps, resends, timeouts, quote pulls
python3 -m feedguard verify-orders                # OMS view of every order == gateway view?
ss -tnpi '( dport = :30300 )'                     # TCP state, rtt, retransmits on the FIX connection
```

## QuotesPulled
**Impact:** critical, but working as designed. Market data is not trusted (feed down, a gap not closing, or the book being rebuilt), so the OMS cancelled every live order and is not sending new ones. We are out of the market.
**Confirm:** `/health` on the OMS shows `quotes pulled: <reason>`. The reason comes from the feed handler's `/health`.
**Act:** fix the market-data problem. Follow FeedDown, FeedGapStuck or FeedSnapshotRecovery. Quoting resumes **automatically** once the handler reports `book_trusted`. Do not override the kill switch while the book is untrusted. Check that `open_orders` reached 0. If it didn't, the cancels themselves are stuck: see OrdersUnacknowledged.
In the [kill switch drill](postmortems/2026-12-19-feed-kill-switch-and-hung-gateway.md), all 39 open quotes were cancelled 0.80 s after both lines went dark.
**Escalate:** tell the desk immediately that we are flat and why.

## OrderSessionDown
**Impact:** critical. We cannot send orders and, more importantly, **cannot cancel** the orders already resting at the exchange.
**Confirm:** `/events` gives the reason: `heartbeat timeout` (the gateway stopped responding), `connection reset`, `no Logon reply`, `MsgSeqNum too low`, or a `peer_logout` with text.
**Act:**
1. `connect_failed`: run `nc -vz <gw> <port>` and `ip route get <gw>`, and check firewall rules. Is the venue's session window open?
2. Repeated `no Logon reply`: the gateway accepts TCP but not our logon. That means the gateway is hung, or our CompID or password is wrong. Call the venue.
3. `MsgSeqNum too low`: the two sides disagree about history, usually because a side was restarted with reset sequence numbers. Agree with the venue on a sequence reset. **Never reset sequence numbers on our side alone.**
4. While the session is down, ask the venue's support desk to **cancel our open orders on their side**, or rely on cancel-on-disconnect if the venue offers it.
**Escalate:** right away to the venue and the desk.

## OrdersUnacknowledged
**Impact:** critical. Orders are in an unknown state: they may be live at the exchange without our knowledge.
**Act:** check whether the session is up (`OrderSessionDown`), whether acks are just slow (`OrderAckLatencyHigh`), or whether the gateway is hung (TestRequests unanswered). Unacked orders still pending after the session recovers are resolved by resend. Run `verify-orders` to confirm nothing is missing.

## OrderSessionFlapping
**Impact:** warning. Every reconnect forces a resend, and while the session is down we cannot cancel.
**Act:** look at `ss -ti` for TCP retransmits and RTT, check the interface counters (`ip -s link`), and grep the events for the disconnect reasons. If every reason is the same (for example heartbeat timeout), check whether the heartbeat interval is too tight for the network, or whether either process is pausing (CPU, GC).

## OrderSessionSeqGap
**Impact:** warning. Messages from the gateway were lost and recovered with ResendRequest (PossDup). Nothing is lost if `gap_filled` follows.
**Act:** confirm `gap_filled` follows each `seq_gap` in `/events`. A one-off gap is noise. Repeated gaps point to a network or venue problem: open a ticket quoting the sequence ranges.

## OrderRejectRateHigh
**Impact:** warning, which can become critical. The rejects carry their reason as a label: `sum by (reason) (rate(feedguard_oms_rejects_total[5m]))`.
- `throttle exceeded`: we are sending faster than our message rate limit, possibly a runaway strategy. Consider stopping it.
- `risk limit breached`: a pre-trade risk limit at the venue or broker. Check positions and limits with the desk.
- `unknown symbol`, `invalid price` or `invalid quantity`: bad reference data, or a strategy bug after a deploy. Roll back.
**Escalate:** to the strategy owner. Pause the strategy if the rejects are self-inflicted.

## OrderAckLatencyHigh
**Impact:** warning. Our quotes react slowly. Check our side (CPU, `ss -ti` RTT) against the venue side (their status page, other firms reporting). Compare with market-data latency: if both are high, the shared network path is the likely cause.
