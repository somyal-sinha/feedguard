#!/usr/bin/env python3
"""Runs the full stack through a scripted incident timeline and renders README images from what it captured.

    python3 scripts/capture.py            # writes docs/img/*.svg

Outputs (all generated from real runs, nothing drawn by hand):
  docs/img/top-healthy.svg         `feedguard top` in steady state
  docs/img/top-line-down.svg       ... while line B is down (DEGRADED, retransmits)
  docs/img/top-kill-switch.svg     ... while both lines are down (feed DOWN, quotes pulled)
  docs/img/top-hung-gateway.svg    ... while the gateway is hung (order session DOWN)
  docs/img/incident-timeline.svg   metrics sampled every 100 ms across all incidents
"""
from __future__ import annotations

import html
import os
import re
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from feedguard.harness import Cluster  # noqa: E402

IMG = os.path.join(ROOT, "docs", "img")

# ---------------------------------------------------------------------------- terminal -> SVG

ANSI = re.compile(r"\x1b\[([0-9;]*)([A-Za-z])")
COLORS = {"31": "#ff6b6b", "32": "#5fd068", "33": "#f5c542", None: "#d8dee9"}


def terminal_svg(text: str, title: str, path: str, cols: int = 118) -> None:
    lines = text.rstrip("\n").split("\n")
    cw, lh, pad, top = 7.8, 17, 14, 34
    width = int(cols * cw + 2 * pad)
    height = int(top + len(lines) * lh + pad)
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
           '<rect width="100%" height="100%" rx="8" fill="#1e222a"/>',
           '<rect width="100%" height="26" rx="8" fill="#2c313c"/><rect y="18" width="100%" height="8" fill="#2c313c"/>',
           '<circle cx="16" cy="13" r="5" fill="#ff5f56"/><circle cx="32" cy="13" r="5" fill="#ffbd2e"/>'
           '<circle cx="48" cy="13" r="5" fill="#27c93f"/>',
           f'<text x="{width / 2}" y="17" fill="#9aa3b2" font-family="monospace" font-size="12" text-anchor="middle">'
           f'{html.escape(title)}</text>',
           '<g font-family="DejaVu Sans Mono, Menlo, Consolas, monospace" font-size="13" xml:space="preserve">']
    for i, line in enumerate(lines):
        y = top + (i + 1) * lh - 4
        color, bold, pos, spans = None, False, 0, []
        for m in list(ANSI.finditer(line)) + [None]:
            end = m.start() if m else len(line)
            seg = line[pos:end]
            if seg:
                w = ' font-weight="bold"' if bold else ""
                spans.append(f'<tspan fill="{COLORS.get(color, COLORS[None])}"{w}>{html.escape(seg)}</tspan>')
            if m is None:
                break
            pos = m.end()
            if m.group(2) == "m":
                codes = m.group(1).split(";") if m.group(1) else ["0"]
                for c in codes:
                    if c in ("0", ""):
                        color, bold = None, False
                    elif c == "1":
                        bold = True
                    elif c in COLORS:
                        color = c
        out.append(f'<text x="{pad}" y="{y}">{"".join(spans)}</text>')
    out.append("</g></svg>")
    with open(path, "w") as fh:
        fh.write("\n".join(out))


def capture_top(c: Cluster, title: str, name: str) -> None:
    r = subprocess.run([sys.executable, "-m", "feedguard", "top", "--once", "--handler", c.http, "--oms", c.oms_http],
                       cwd=ROOT, capture_output=True, text=True, timeout=10)
    text = r.stdout.replace("\x1b[2J\x1b[H", "")
    text = re.sub(r"\d{2}:\d{2}:\d{2}", lambda m: m.group(0), text)
    terminal_svg(text, title, os.path.join(IMG, name))
    print(f"  captured {name}")


# ---------------------------------------------------------------------------- charts -> SVG

def chart_svg(series_panels: list, incidents: list, t_end: float, path: str) -> None:
    """series_panels: [(title, unit, [(label, color, [(t, v)])], ymax or None)]."""
    W, left, right, ph, gap, top = 1100, 70, 20, 120, 34, 78
    H = top + len(series_panels) * (ph + gap) + 30
    pw = W - left - right
    sx = lambda t: left + t / t_end * pw  # noqa: E731
    o = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" font-family="Helvetica, Arial, sans-serif">',
         '<rect width="100%" height="100%" fill="#ffffff"/>',
         f'<text x="{left}" y="24" font-size="16" font-weight="bold" fill="#1f2933">Incident timeline: '
         f'metrics sampled every 100 ms during a scripted game day</text>']
    for k, (t0, t1, label, color) in enumerate(incidents):
        o.append(f'<rect x="{sx(t0):.1f}" y="{top - 30 + 12 * (k % 2)}" width="{max(2, sx(t1) - sx(t0)):.1f}" '
                 f'height="{H - top - 22 + 30 - 12 * (k % 2)}" fill="{color}" opacity="0.13"/>')
        o.append(f'<text x="{sx(t0) + 3:.1f}" y="{top - 20 + 12 * (k % 2)}" font-size="10.5" fill="#52606d">'
                 f'{html.escape(label)}</text>')
    for i, (title, unit, lines, ymax) in enumerate(series_panels):
        y0 = top + 12 + i * (ph + gap)
        vals = [v for _, _, pts in lines for _, v in pts]
        hi = ymax if ymax is not None else (max(vals) * 1.1 if vals and max(vals) > 0 else 1)
        sy = lambda v: y0 + ph - (v / hi) * ph * 0.92  # noqa: E731  (headroom so flat-top lines stay visible)
        o.append(f'<text x="{left}" y="{y0 - 4}" font-size="12.5" font-weight="bold" fill="#323f4b">{html.escape(title)}</text>')
        o.append(f'<rect x="{left}" y="{y0}" width="{pw}" height="{ph}" fill="none" stroke="#cbd2d9"/>')
        for frac in (0.5, 1.0):
            yy = sy(hi * frac)
            o.append(f'<line x1="{left}" x2="{left + pw}" y1="{yy:.1f}" y2="{yy:.1f}" stroke="#e4e7eb"/>')
            o.append(f'<text x="{left - 6}" y="{yy + 4:.1f}" font-size="10" text-anchor="end" fill="#7b8794">'
                     f'{(f"{hi * frac:,.0f}" if hi >= 10 else f"{hi * frac:g}")}{unit}</text>')
        o.append(f'<text x="{left - 6}" y="{y0 + ph + 4}" font-size="10" text-anchor="end" fill="#7b8794">0</text>')
        lx = left + pw - 8
        for label, color, pts in reversed(lines):
            if pts:
                d = " ".join(f"{'M' if j == 0 else 'L'}{sx(t):.1f},{sy(min(v, hi)):.1f}" for j, (t, v) in enumerate(pts))
                o.append(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="1.6"/>')
            o.append(f'<text x="{lx}" y="{y0 + 14}" font-size="10.5" text-anchor="end" fill="{color}">{html.escape(label)}</text>')
            lx -= 9 + 6.2 * len(label)
    ya = H - 22
    for s in range(0, int(t_end) + 1, 2):
        o.append(f'<text x="{sx(s):.1f}" y="{ya + 12}" font-size="10" text-anchor="middle" fill="#7b8794">{s}s</text>')
    o.append("</svg>")
    with open(path, "w") as fh:
        fh.write("\n".join(o))


# ---------------------------------------------------------------------------- scenario

def main() -> int:
    os.makedirs(IMG, exist_ok=True)
    c = Cluster(rate=10_000, orders=True, order_rate=40)
    samples: list[dict] = []
    stop = threading.Event()
    t0 = time.monotonic()

    def sampler() -> None:
        while not stop.is_set():
            try:
                h, o = c.status(), c.oms_status()
                samples.append({"t": time.monotonic() - t0, "delivered": h["delivered"],
                                "retx": h["retransmit"]["msgs"], "feed": h["health"]["status"],
                                "lines_up": sum(l["up"] for l in h["health"]["lines"].values()),
                                "open": o["health"]["open_orders"], "pulled": o["health"]["quotes_pulled"],
                                "session_up": o["session"]["state"] == "ACTIVE",
                                "pending_ack_ms": o["health"]["oldest_pending_ack_ms"],
                                "orders": o["orders_sent"], "possdup": o["session"]["possdup_received"]})
            except Exception:
                pass
            time.sleep(0.1)

    th = threading.Thread(target=sampler, daemon=True)
    th.start()
    incidents = []

    def at(t: float) -> None:
        time.sleep(max(0.0, t - (time.monotonic() - t0)))

    try:
        at(2.0)
        capture_top(c, "feedguard top - steady state", "top-healthy.svg")
        at(3.0)
        c.fault(line="A", drop=0.03)
        c.fault(line="B", down="true")
        at(4.6)
        capture_top(c, "feedguard top - line B down, 3% loss on line A", "top-line-down.svg")
        at(6.0)
        c.fault(line="B", down="false")
        c.fault(line="A", drop=0)
        incidents.append((3.0, 6.0, "line B down + 3% loss on A", "#f5a623"))
        at(8.0)
        c.fault(line="A", down="true")
        c.fault(line="B", down="true")
        at(9.6)
        capture_top(c, "feedguard top - both lines down: kill switch pulls all quotes", "top-kill-switch.svg")
        at(10.5)
        c.fault(line="A", down="false")
        c.fault(line="B", down="false")
        incidents.append((8.0, 10.5, "both lines down (kill switch)", "#e12d39"))
        at(13.0)
        c.gw(silence_s=2.5)
        at(14.8)
        capture_top(c, "feedguard top - order gateway hung: TestRequest, heartbeat timeout", "top-hung-gateway.svg")
        incidents.append((13.0, 15.5, "gateway hung", "#8e44ad"))
        at(18.5)
        c.gw(lose_next=10)
        incidents.append((18.5, 18.8, "10 exec reports lost", "#2680c2"))
        at(20.0)
        c.gw(drop_connection=1)
        incidents.append((20.0, 20.3, "TCP reset", "#2680c2"))
        at(23.0)
    finally:
        stop.set()
        th.join(1)
        rc_feed, vf = c.verify()
        rc_ord, vo = c.verify_orders()
        c.close()
    print(f"  feed verification: {vf['result']}  order verification: {vo['result']}")

    def rate(key: str):
        pts = []
        for a, b in zip(samples, samples[1:]):
            dt = b["t"] - a["t"]
            if dt > 0:
                pts.append((b["t"], max(0.0, (b[key] - a[key]) / dt)))
        return pts

    t_end = samples[-1]["t"]
    panels = [
        ("Market data: messages delivered to the book per second", "", [("msgs/s", "#2680c2", rate("delivered"))], None),
        ("Market data: messages recovered by TCP retransmission per second", "", [("retransmitted/s", "#e12d39", rate("retx"))], None),
        ("Market data: lines up", "", [("lines up", "#3e8e41", [(s["t"], s["lines_up"]) for s in samples])], 2),
        ("Orders: open quotes at the exchange", "", [("open orders", "#8e44ad", [(s["t"], s["open"]) for s in samples]),
                                                     ("quotes pulled (x40)", "#e12d39", [(s["t"], 40 * s["pulled"]) for s in samples])], None),
        ("Order session: logged on (1) / down (0)", "", [("session up", "#3e8e41", [(s["t"], int(s["session_up"])) for s in samples])], 1),
        ("Order session: messages recovered via ResendRequest (PossDup), cumulative", "",
         [("PossDup received", "#2680c2", [(s["t"], s["possdup"]) for s in samples])], None),
    ]
    chart_svg(panels, incidents, t_end, os.path.join(IMG, "incident-timeline.svg"))
    print("  rendered incident-timeline.svg")
    return rc_feed or rc_ord


if __name__ == "__main__":
    sys.exit(main())
