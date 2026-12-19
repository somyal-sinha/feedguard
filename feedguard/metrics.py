"""Tiny dependency-free Prometheus exposition + HTTP endpoint helpers."""
from __future__ import annotations

import json
import threading
from bisect import bisect_left
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable
from urllib.parse import parse_qs, urlparse


def _labels(labels: dict | None) -> str:
    if not labels:
        return ""
    inner = ",".join(f'{k}="{v}"' for k, v in labels.items())
    return "{" + inner + "}"


class Histogram:
    def __init__(self, buckets: list[float]) -> None:
        self.buckets = sorted(buckets)
        self.counts = [0] * (len(self.buckets) + 1)
        self.sum = 0.0
        self.count = 0

    def observe(self, v: float) -> None:
        self.counts[bisect_left(self.buckets, v)] += 1
        self.sum += v
        self.count += 1

    def quantile(self, q: float) -> float:
        """Upper bucket bound containing the q-quantile (0..1); inf if beyond the last bucket."""
        if not self.count:
            return 0.0
        rank, seen = q * self.count, 0
        for i, c in enumerate(self.counts):
            seen += c
            if seen >= rank:
                return self.buckets[i] if i < len(self.buckets) else float("inf")
        return float("inf")


class Exposition:
    """Builds one /metrics response."""

    def __init__(self, prefix: str) -> None:
        self.prefix = prefix
        self.lines: list[str] = []
        self._seen: set[str] = set()

    def _head(self, name: str, kind: str, help_: str) -> str:
        full = f"{self.prefix}_{name}"
        if full not in self._seen:
            self._seen.add(full)
            self.lines.append(f"# HELP {full} {help_}")
            self.lines.append(f"# TYPE {full} {kind}")
        return full

    def counter(self, name: str, help_: str, value: float, labels: dict | None = None) -> None:
        full = self._head(name, "counter", help_)
        self.lines.append(f"{full}{_labels(labels)} {value}")

    def gauge(self, name: str, help_: str, value: float, labels: dict | None = None) -> None:
        full = self._head(name, "gauge", help_)
        self.lines.append(f"{full}{_labels(labels)} {value}")

    def histogram(self, name: str, help_: str, h: Histogram, labels: dict | None = None) -> None:
        full = self._head(name, "histogram", help_)
        labels = labels or {}
        cum = 0
        for b, c in zip(h.buckets, h.counts):
            cum += c
            self.lines.append(f"{full}_bucket{_labels({**labels, 'le': b})} {cum}")
        self.lines.append(f"{full}_bucket{_labels({**labels, 'le': '+Inf'})} {h.count}")
        self.lines.append(f"{full}_sum{_labels(labels)} {h.sum}")
        self.lines.append(f"{full}_count{_labels(labels)} {h.count}")

    def text(self) -> str:
        return "\n".join(self.lines) + "\n"


# A route returns (http_status, payload). dict/list payloads are sent as JSON, str as text.
Route = Callable[[dict], tuple[int, object]]


def serve_http(host: str, port: int, routes: dict[str, Route]) -> ThreadingHTTPServer:
    class H(BaseHTTPRequestHandler):
        def _go(self) -> None:
            u = urlparse(self.path)
            fn = routes.get(u.path)
            if fn is None:
                status, payload = 404, {"error": "not found", "routes": sorted(routes)}
            else:
                q = {k: v[-1] for k, v in parse_qs(u.query).items()}
                try:
                    status, payload = fn(q)
                except Exception as e:  # report, don't kill the server thread
                    status, payload = 500, {"error": repr(e)}
            if isinstance(payload, str):
                body, ctype = payload.encode(), "text/plain; version=0.0.4"
            else:
                body, ctype = json.dumps(payload, indent=1).encode(), "application/json"
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_GET = _go
        do_POST = _go

        def log_message(self, *args) -> None:  # silence per-request logging
            pass

    srv = ThreadingHTTPServer((host, port), H)
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, name=f"http-{port}", daemon=True).start()
    return srv
