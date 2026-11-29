#!/usr/bin/env python3
"""Create a demo tenant + API key, ingest sample logs, add an alert rule.

Usage:
    python3 scripts/seed_demo.py
    ADMIN_TOKEN=... python3 scripts/seed_demo.py --base-url http://localhost:8000

Stdlib only, so it runs anywhere Python 3.10+ is available.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import urllib.request

LEVELS = ["INFO", "INFO", "INFO", "WARN", "ERROR", "DEBUG"]
SERVICES = ["api", "worker", "checkout", "auth"]
MESSAGES = [
    "request completed", "db query slow", "timeout calling upstream",
    "cache miss", "payment processed", "retrying connection", "health check ok",
]


def call(base_url: str, method: str, path: str, body=None, headers=None):
    req = urllib.request.Request(
        base_url + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json", **(headers or {})},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode() or "{}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--admin-token", default=os.environ.get("ADMIN_TOKEN", "change-me-admin-token"))
    parser.add_argument("--name", default="Demo Tenant")
    parser.add_argument("--events", type=int, default=500)
    args = parser.parse_args()

    tenant = call(args.base_url, "POST", "/v1/admin/tenants",
                  {"name": args.name}, {"X-Admin-Token": args.admin_token})
    api_key = tenant["api_key"]
    print(f"Tenant:  {tenant['tenant_id']}")
    print(f"API key: {api_key}  (shown once; only its hash is stored)")

    events = [{
        "level": random.choice(LEVELS),
        "service": random.choice(SERVICES),
        "message": random.choice(MESSAGES),
        "fields": {"region": "us-east", "version": "1.4.2"},
        "trace_id": f"{random.getrandbits(32):08x}",
    } for _ in range(args.events)]
    result = call(args.base_url, "POST", "/v1/ingest", {"events": events},
                  {"X-API-Key": api_key})
    print(f"Ingested: {result['accepted']} events")

    rule = call(args.base_url, "POST", "/v1/alert-rules", {
        "name": "Error spike", "dsl": "level:ERROR", "rule_type": "threshold",
        "threshold_value": 50, "window_minutes": 5, "min_count": 10,
    }, {"X-API-Key": api_key})
    print(f"Alert rule: {rule['id']}")
    print("\nOpen http://localhost:8080 and paste the API key above.")
    print(f'Query example: curl -H "X-API-Key: {api_key}" -H "Content-Type: application/json" '
          f'-d \'{{"dsl":"level:ERROR"}}\' {args.base_url}/v1/query')


if __name__ == "__main__":
    main()
