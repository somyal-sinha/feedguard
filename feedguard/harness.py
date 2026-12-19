"""Starts a real exchange + handler pair on random ports/groups. Used by the tests and the game-day runner."""
from __future__ import annotations

import json
import os
import random
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def get(url: str):
    with urllib.request.urlopen(url, timeout=3) as r:
        return json.loads(r.read())


def wait_for(fn, timeout=10.0, interval=0.05):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = fn()
            if last:
                return last
        except OSError:
            pass
        time.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s (last={last!r})")


class Cluster:
    def __init__(self, rate=5000, window=200_000, start_handler=True, log_dir=None, log_level="WARNING"):
        self.log_dir, self.log_level = log_dir, log_level
        r = random.Random()
        g = f"239.{r.randint(20, 250)}.{r.randint(0, 255)}"
        self.line_a = f"{g}.1:{free_port()}"
        self.line_b = f"{g}.2:{free_port()}"
        self.recovery = f"127.0.0.1:{free_port()}"
        self.control = f"127.0.0.1:{free_port()}"
        self.http = f"127.0.0.1:{free_port()}"
        common = ["--line-a", self.line_a, "--line-b", self.line_b, "--recovery", self.recovery]
        self.procs = []
        self.exchange = self._spawn(["exchange", *common, "--control", self.control, "--rate", str(rate),
                                     "--window", str(window)])
        wait_for(lambda: get(f"http://{self.control}/status"))
        self.handler_args = ["handler", *common, "--http", self.http, "--stale-after", "0.6"]
        if start_handler:
            self.start_handler()

    def _spawn(self, args):
        # Logs go to a file (or nowhere): an unread pipe would eventually block the child.
        out = open(os.path.join(self.log_dir, f"{args[0]}.log"), "a") if self.log_dir else subprocess.DEVNULL
        p = subprocess.Popen([sys.executable, "-m", "feedguard", "--log-level", self.log_level, *args], cwd=ROOT,
                             stdout=out, stderr=subprocess.STDOUT)
        if out is not subprocess.DEVNULL:
            out.close()
        self.procs.append(p)
        return p

    def start_handler(self):
        self.handler = self._spawn(self.handler_args)
        wait_for(lambda: get(f"http://{self.http}/health")["status"] == "OK")

    def fault(self, **q):
        return get(f"http://{self.control}/fault?" + "&".join(f"{k}={v}" for k, v in q.items()))

    def exchange_status(self):
        return get(f"http://{self.control}/status")

    def events(self, n=200):
        return get(f"http://{self.http}/events?n={n}")

    def metrics_text(self):
        with urllib.request.urlopen(f"http://{self.http}/metrics", timeout=3) as r:
            return r.read().decode()

    def status(self):
        return get(f"http://{self.http}/status")

    def health(self):
        try:
            return get(f"http://{self.http}/health")
        except urllib.error.HTTPError as e:  # 503 when DOWN still carries the JSON body
            return json.loads(e.read())

    def verify(self):
        out = subprocess.run([sys.executable, "-m", "feedguard", "verify", "--control", self.control,
                              "--handler", self.http, "--timeout", "8"], cwd=ROOT, capture_output=True, text=True,
                             timeout=30)
        return out.returncode, json.loads(out.stdout)

    def close(self):
        for p in self.procs:
            p.terminate()
        for p in self.procs:
            try:
                p.wait(5)
            except subprocess.TimeoutExpired:
                p.kill()


