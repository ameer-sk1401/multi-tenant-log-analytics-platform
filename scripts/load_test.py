#!/usr/bin/env python3
"""Ingestion load test: measure sustained events/sec and latency.

Usage:
    API_KEY=log_... python3 scripts/load_test.py --rate 5000 --duration 60

Notes:
- The default per-tenant rate limit (500 events/sec refill) will throttle
  this test. Raise RATE_LIMIT_CAPACITY / RATE_LIMIT_REFILL_PER_SEC on the
  API for load testing, then restore production limits.
- Throughput depends on Kafka partitions, consumer replicas, batch size,
  and ClickHouse resources. Scale those (see README "Scaling") and re-run
  before quoting any events/sec number.

Stdlib only.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import threading
import time
import urllib.error
import urllib.request

LEVELS = ["INFO", "WARN", "ERROR", "DEBUG"]
SERVICES = ["api", "worker", "checkout", "auth"]


def make_batch(size: int, seq: int) -> bytes:
    events = [{
        "level": LEVELS[(seq + i) % len(LEVELS)],
        "service": SERVICES[(seq + i) % len(SERVICES)],
        "message": f"load test event {seq + i}",
        "fields": {"region": "us-east", "source": "load_test"},
        "trace_id": f"{seq + i:08x}",
    } for i in range(size)]
    return json.dumps({"events": events}).encode()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--api-key", default=os.environ.get("API_KEY", ""))
    parser.add_argument("--rate", type=float, default=1000, help="target events/sec")
    parser.add_argument("--duration", type=float, default=30, help="seconds")
    parser.add_argument("--batch", type=int, default=100, help="events per request")
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()
    if not args.api_key:
        parser.error("set --api-key or API_KEY")

    latencies: list[float] = []
    accepted = 0
    errors = 0
    lock = threading.Lock()
    stop_at = time.time() + args.duration
    interval = args.batch / args.rate * args.workers  # per-worker pacing

    def worker(worker_id: int) -> None:
        nonlocal accepted, errors
        seq = worker_id * 10_000_000
        next_send = time.time()
        while time.time() < stop_at:
            payload = make_batch(args.batch, seq)
            seq += args.batch
            req = urllib.request.Request(
                args.base_url + "/v1/ingest", method="POST", data=payload,
                headers={"Content-Type": "application/json", "X-API-Key": args.api_key},
            )
            started = time.perf_counter()
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    body = json.loads(resp.read().decode())
                with lock:
                    accepted += int(body.get("accepted", 0))
                    latencies.append((time.perf_counter() - started) * 1000)
            except (urllib.error.URLError, TimeoutError, ValueError):
                with lock:
                    errors += 1
            next_send += interval
            delay = next_send - time.time()
            if delay > 0:
                time.sleep(delay)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(args.workers)]
    started = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.time() - started

    print(f"Duration:        {elapsed:.1f}s")
    print(f"Accepted events: {accepted}")
    print(f"Throughput:      {accepted / elapsed:.0f} events/sec")
    print(f"Failed requests: {errors}")
    if latencies:
        latencies.sort()
        p95 = latencies[min(len(latencies) - 1, int(len(latencies) * 0.95))]
        print(f"Request latency: p50 {statistics.median(latencies):.0f}ms, p95 {p95:.0f}ms")
    print("Check consumer lag and ClickHouse insert rate before trusting this number.")


if __name__ == "__main__":
    main()
