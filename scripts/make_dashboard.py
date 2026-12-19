#!/usr/bin/env python3
"""Generates monitoring/grafana/dashboards/feedguard.json (feed + order-entry rows)."""
import json
import os

DS = {"type": "prometheus", "uid": "prom"}
G, Y, R = "green", "yellow", "red"
panels: list = []
y = 0


def panel(title, kind, exprs, x, w, h=7, unit=None, thresholds=None, mappings=None):
    p = {"title": title, "type": kind, "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "targets": [{"expr": e, "legendFormat": l, "refId": chr(65 + i), "datasource": DS} for i, (e, l) in enumerate(exprs)],
         "fieldConfig": {"defaults": {}, "overrides": []}}
    if unit:
        p["fieldConfig"]["defaults"]["unit"] = unit
    if thresholds:
        p["fieldConfig"]["defaults"]["thresholds"] = {"mode": "absolute", "steps": thresholds}
    if mappings:
        p["fieldConfig"]["defaults"]["mappings"] = mappings
    panels.append(p)


def row(title):
    global y
    panels.append({"type": "row", "title": title, "collapsed": False, "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}})
    y += 1


HEALTH = [{"type": "value", "options": {"0": {"text": "OK", "color": G}, "1": {"text": "DEGRADED", "color": Y},
                                        "2": {"text": "DOWN", "color": R}}}]
UPDOWN = [{"type": "value", "options": {"0": {"text": "DOWN", "color": R}, "1": {"text": "UP", "color": G}}}]
BAD_IF_ONE = [{"color": G, "value": None}, {"color": R, "value": 1}]

row("Market data")
panel("Feed health", "stat", [("feedguard_health", "")], 0, 4, 5, mappings=HEALTH,
      thresholds=[{"color": G, "value": None}, {"color": Y, "value": 1}, {"color": R, "value": 2}])
panel("Line up", "stat", [("feedguard_line_up", "line {{line}}")], 4, 5, 5, mappings=UPDOWN,
      thresholds=[{"color": R, "value": None}, {"color": G, "value": 1}])
panel("Missing msgs", "stat", [("feedguard_missing_msgs", "")], 9, 5, 5, thresholds=BAD_IF_ONE)
panel("Book integrity errors (5m)", "stat", [("increase(feedguard_book_integrity_errors_total[5m])", "")], 14, 5, 5,
      thresholds=BAD_IF_ONE)
panel("Live orders in book", "stat", [("feedguard_book_orders", "")], 19, 5, 5)
y += 5
panel("Messages delivered / s", "timeseries", [("rate(feedguard_msgs_delivered_total[10s])", "msgs/s")], 0, 12, unit="ops")
panel("A/B race: which line delivered first", "timeseries",
      [("rate(feedguard_line_first_msgs_total[10s])", "line {{line}}")], 12, 12, unit="ops")
y += 7
panel("Gaps", "timeseries", [("increase(feedguard_gaps_detected_total[30s])", "detected"),
                              ("increase(feedguard_gaps_healed_total[30s])", "healed by other line"),
                              ("increase(feedguard_gaps_recovered_total[30s])", "recovered")], 0, 12)
panel("Gap recovery time", "timeseries",
      [("histogram_quantile(0.5, rate(feedguard_gap_recovery_ms_bucket[1m]))", "p50"),
       ("histogram_quantile(0.99, rate(feedguard_gap_recovery_ms_bucket[1m]))", "p99")], 12, 12, unit="ms")
y += 7
panel("Line latency p99", "timeseries",
      [("histogram_quantile(0.99, sum by (line, le) (rate(feedguard_line_latency_us_bucket[1m])))", "line {{line}}")],
      0, 12, unit="µs")
panel("Recovery traffic", "timeseries", [("rate(feedguard_retransmitted_msgs_total[10s])", "retransmitted msgs/s"),
                                         ("increase(feedguard_snapshots_applied_total[1m])", "snapshots"),
                                         ("increase(feedguard_recovery_failures_total[1m])", "failed requests")], 12, 12)
y += 7

row("Order entry (FIX)")
panel("Order session", "stat", [("feedguard_oms_session_up", "")], 0, 4, 5, mappings=UPDOWN,
      thresholds=[{"color": R, "value": None}, {"color": G, "value": 1}])
panel("Quoting", "stat", [("feedguard_oms_quotes_pulled", "")], 4, 5, 5,
      mappings=[{"type": "value", "options": {"0": {"text": "QUOTING", "color": G}, "1": {"text": "PULLED", "color": R}}}],
      thresholds=BAD_IF_ONE)
panel("Open orders", "stat", [("feedguard_oms_open_orders", "")], 9, 5, 5)
panel("Oldest unacked order", "stat", [("feedguard_oms_oldest_pending_ack_ms", "")], 14, 5, 5, unit="ms",
      thresholds=[{"color": G, "value": None}, {"color": Y, "value": 250}, {"color": R, "value": 1000}])
panel("Disconnects (1h)", "stat", [("increase(feedguard_oms_disconnects_total[1h])", "")], 19, 5, 5,
      thresholds=[{"color": G, "value": None}, {"color": Y, "value": 1}, {"color": R, "value": 4}])
y += 5
panel("Order flow / s", "timeseries", [("rate(feedguard_oms_orders_sent_total[10s])", "sent"),
                                       ("rate(feedguard_oms_acks_total[10s])", "acked"),
                                       ("rate(feedguard_oms_fills_total[10s])", "fills"),
                                       ("rate(feedguard_oms_cancels_total[10s])", "cancelled"),
                                       ("sum(rate(feedguard_oms_rejects_total[10s]))", "rejected")], 0, 12, unit="ops")
panel("Ack latency", "timeseries",
      [("histogram_quantile(0.5, rate(feedguard_oms_ack_latency_ms_bucket[1m]))", "p50"),
       ("histogram_quantile(0.99, rate(feedguard_oms_ack_latency_ms_bucket[1m]))", "p99")], 12, 12, unit="ms")
y += 7
panel("Rejects by reason", "timeseries", [("sum by (reason) (rate(feedguard_oms_rejects_total[1m]))", "{{reason}}")],
      0, 12, unit="ops")
panel("Session recovery", "timeseries", [("increase(feedguard_oms_seq_gaps_total[1m])", "seq gaps"),
                                         ("increase(feedguard_oms_possdup_received_total[1m])", "PossDup msgs received"),
                                         ("increase(feedguard_oms_test_requests_sent_total[1m])", "TestRequests"),
                                         ("increase(feedguard_oms_heartbeat_timeouts_total[1m])", "heartbeat timeouts")],
      12, 12)

dash = {"title": "FeedGuard — market data & order entry", "uid": "feedguard", "schemaVersion": 39, "refresh": "1s",
        "time": {"from": "now-15m", "to": "now"}, "tags": ["feedguard", "tradeops"], "panels": panels}
out = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "monitoring/grafana/dashboards/feedguard.json")
with open(out, "w") as fh:
    json.dump(dash, fh, indent=1)
print(f"wrote {out}: {len(panels)} panels")
