"""Alerting engine: Celery Beat evaluates rules every minute.

Rule types:
- threshold: fire when matching log count in the window exceeds a value.
- anomaly:   fire when the current minute's count has a rolling z-score
             >= threshold against the previous 60 minutes (with a
             minimum-count guard against tiny-volume noise).

Fired alerts are deduplicated by fingerprint (tenant + rule + time bucket)
in Redis and in PostgreSQL, then routed to Slack and/or email with
exponential-backoff retries.
"""
from __future__ import annotations

import asyncio
import json
import logging
import smtplib
import time
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage

import httpx
from celery import Celery

from .alerting import alert_fingerprint, should_fire_anomaly, should_fire_threshold, time_bucket
from .config import get_settings
from .db import clickhouse_query, get_pg_pool, get_redis, tenant_conn
from .dsl import compile_count, parse_dsl

log = logging.getLogger("alerts")
settings = get_settings()

celery = Celery("alerts", broker=settings.redis_url, backend=settings.redis_url)
celery.conf.beat_schedule = {
    "evaluate-alert-rules": {"task": "app.celery_app.evaluate_alert_rules", "schedule": 60.0}
}
celery.conf.timezone = "UTC"


def _send_slack(webhook: str, text: str) -> None:
    last_exc: Exception | None = None
    for attempt in range(4):
        try:
            resp = httpx.post(webhook, json={"text": text}, timeout=10)
            resp.raise_for_status()
            return
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            time.sleep(min(2 ** attempt, 30))  # exponential backoff: 1s, 2s, 4s
    raise RuntimeError(f"Slack delivery failed: {last_exc}")


def _send_email(to_addr: str, subject: str, body: str) -> None:
    if not settings.smtp_host:
        log.info("SMTP not configured; skipping email to %s", to_addr)
        return
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = settings.smtp_from
    msg["To"] = to_addr
    msg.set_content(body)
    last_exc: Exception | None = None
    for attempt in range(4):
        try:
            with smtplib.SMTP(settings.smtp_host, settings.smtp_port, timeout=15) as smtp:
                smtp.starttls()
                if settings.smtp_user:
                    smtp.login(settings.smtp_user, settings.smtp_password)
                smtp.send_message(msg)
            return
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            time.sleep(min(2 ** attempt, 30))
    raise RuntimeError(f"Email delivery failed: {last_exc}")


async def _minute_baseline(tenant_id: str, end: datetime) -> list[float]:
    start = end - timedelta(minutes=61)
    result = await clickhouse_query(
        "SELECT minute, sum(cnt) FROM logs_per_minute"
        " WHERE tenant_id = {tenant_id:UUID}"
        " AND minute >= {start:DateTime64(3)} AND minute < {end:DateTime64(3)}"
        " GROUP BY minute ORDER BY minute",
        {"tenant_id": tenant_id, "start": start, "end": end},
    )
    by_minute = {}
    for r in result.result_rows:
        minute = r[0]
        if minute.tzinfo is None:
            minute = minute.replace(tzinfo=timezone.utc)
        by_minute[minute] = float(r[1])
    series: list[float] = []
    cursor = start.replace(second=0, microsecond=0)
    while cursor < end:
        series.append(by_minute.get(cursor, 0.0))
        cursor += timedelta(minutes=1)
    return series


async def _evaluate() -> dict:
    pool = await get_pg_pool()
    rules = await pool.fetch("SELECT * FROM list_enabled_alert_rules()")
    now = datetime.now(timezone.utc)
    fired = 0
    for rule in rules:
        tenant_id = str(rule["tenant_id"])
        rule_id = str(rule["id"])
        try:
            node = parse_dsl(rule["dsl"])
        except Exception as exc:  # noqa: BLE001
            log.warning("Skipping rule %s with invalid DSL: %s", rule_id, exc)
            continue

        detail: dict = {}
        if rule["rule_type"] == "anomaly":
            series = await _minute_baseline(tenant_id, now)
            current = int(series[-1]) if series else 0
            baseline = series[:-1][-60:]
            fire, z = should_fire_anomaly(
                current, baseline, float(rule["threshold_value"]), int(rule["min_count"])
            )
            detail = {"current_minute_count": current, "z_score": round(z, 3)}
        else:
            start = now - timedelta(minutes=int(rule["window_minutes"]))
            sql, params = compile_count(node, tenant_id, start, now)
            result = await clickhouse_query(sql, params)
            count = int(result.result_rows[0][0]) if result.result_rows else 0
            fire = should_fire_threshold(count, float(rule["threshold_value"]))
            detail = {"count": count, "window_minutes": int(rule["window_minutes"])}

        if not fire:
            continue

        bucket = time_bucket(now, int(rule["window_minutes"]))
        fingerprint = alert_fingerprint(tenant_id, rule_id, bucket)
        redis = get_redis()
        claimed = await redis.set(f"alert-dedup:{fingerprint}", "1", nx=True, ex=7200)
        if not claimed:
            continue  # same alert already fired in this bucket

        payload = {
            "rule_name": rule["name"], "rule_type": rule["rule_type"],
            "dsl": rule["dsl"], **detail, "fired_at": now.isoformat(),
        }
        async with tenant_conn(tenant_id) as conn:
            await conn.execute(
                "INSERT INTO alert_events (id, tenant_id, rule_id, fingerprint, status, payload)"
                " VALUES (gen_random_uuid(), $1, $2, $3, 'fired', $4::jsonb)"
                " ON CONFLICT (fingerprint) DO NOTHING",
                tenant_id, rule_id, fingerprint, json.dumps(payload),
            )
        fired += 1

        channels = rule["channels"]
        if isinstance(channels, str):
            try:
                channels = json.loads(channels)
            except ValueError:
                channels = {}
        if not isinstance(channels, dict):
            channels = {}
        text = (
            f":rotating_light: Alert '{rule['name']}' fired "
            f"({rule['rule_type']}): {json.dumps(detail)} | query: {rule['dsl'] or '(all logs)'}"
        )
        slack = channels.get("slack_webhook") or settings.slack_webhook_url
        if slack:
            await asyncio.to_thread(_send_slack, slack, text)
        email = channels.get("email") or settings.alert_email_to
        if email:
            await asyncio.to_thread(
                _send_email, email, f"[Log Alert] {rule['name']}", text
            )
    return {"rules_evaluated": len(rules), "alerts_fired": fired}


@celery.task(name="app.celery_app.evaluate_alert_rules")
def evaluate_alert_rules() -> dict:
    return asyncio.run(_evaluate())
