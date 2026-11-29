"""FastAPI app: ingestion, query, stats, alert rules, live tail."""
from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from aiokafka import AIOKafkaProducer
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from .config import get_settings
from .db import clickhouse_query, close_pg_pool, get_pg_pool, get_redis, tenant_conn
from .dsl import DSLError, compile_query, evaluate, parse_dsl
from .schemas import AlertRuleIn, IngestBatch, QueryRequest, TenantCreate
from .security import authenticate_api_key, enforce_rate_limit, generate_api_key, hash_api_key, require_tenant

settings = get_settings()
app = FastAPI(title="Multi-Tenant Log Analytics & Alerting Platform")

# Demo-friendly CORS. Restrict allow_origins to your real frontend in production.
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
)

_producer: Optional[AIOKafkaProducer] = None


@app.on_event("startup")
async def startup() -> None:
    global _producer
    _producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        linger_ms=5,
    )
    await _producer.start()


@app.on_event("shutdown")
async def shutdown() -> None:
    if _producer is not None:
        await _producer.stop()
    await close_pg_pool()


def _now() -> datetime:
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Health + admin
# ---------------------------------------------------------------------------

@app.get("/health")
async def health() -> dict:
    checks: dict[str, str] = {}
    try:
        pool = await get_pg_pool()
        await pool.fetchval("SELECT 1")
        checks["postgres"] = "ok"
    except Exception as exc:  # noqa: BLE001
        checks["postgres"] = f"error: {exc}"
    try:
        await get_redis().ping()
        checks["redis"] = "ok"
    except Exception as exc:  # noqa: BLE001
        checks["redis"] = f"error: {exc}"
    try:
        await clickhouse_query("SELECT 1")
        checks["clickhouse"] = "ok"
    except Exception as exc:  # noqa: BLE001
        checks["clickhouse"] = f"error: {exc}"
    checks["kafka_producer"] = "ok" if _producer is not None else "not started"
    status = "ok" if all(v == "ok" for v in checks.values()) else "degraded"
    return {"status": status, "checks": checks}


@app.post("/v1/admin/tenants", status_code=201)
async def create_tenant(
    body: TenantCreate, x_admin_token: str | None = Header(default=None)
) -> dict:
    if x_admin_token != settings.admin_token:
        raise HTTPException(status_code=403, detail="Invalid admin token")
    tenant_id = str(uuid.uuid4())
    api_key = generate_api_key()
    pool = await get_pg_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO tenants (id, name) VALUES ($1, $2)", tenant_id, body.name
            )
            await conn.execute(
                "SELECT set_config('app.current_tenant', $1, true)", tenant_id
            )
            await conn.execute(
                "INSERT INTO api_keys (id, tenant_id, key_hash, prefix) VALUES ($1, $2, $3, $4)",
                str(uuid.uuid4()), tenant_id, hash_api_key(api_key), api_key[:12],
            )
    # The raw key is returned exactly once; only its SHA-256 hash is stored.
    return {"tenant_id": tenant_id, "name": body.name, "api_key": api_key}


# ---------------------------------------------------------------------------
# Ingestion -> Kafka (key = tenant_id, so a tenant's events stay ordered
# per partition and consumers can scale by partition)
# ---------------------------------------------------------------------------

@app.post("/v1/ingest", status_code=202)
async def ingest(body: IngestBatch, tenant_id: str = Depends(require_tenant)) -> dict:
    await enforce_rate_limit(tenant_id, cost=float(len(body.events)))
    if _producer is None:
        raise HTTPException(status_code=503, detail="Kafka producer not ready")
    try:
        for event in body.events:
            payload = {
                "tenant_id": tenant_id,
                "event_id": str(uuid.uuid4()),
                "ts": (event.ts or _now()).astimezone(timezone.utc).isoformat(),
                "level": event.level.upper(),
                "service": event.service,
                "message": event.message,
                "fields": event.fields,
                "trace_id": event.trace_id,
            }
            await _producer.send_and_wait(settings.kafka_topic, value=payload, key=tenant_id)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=f"Kafka unavailable: {exc}")
    return {"accepted": len(body.events)}


# ---------------------------------------------------------------------------
# Query + stats
# ---------------------------------------------------------------------------

def _range(start: Optional[datetime], end: Optional[datetime]) -> tuple[datetime, datetime]:
    end = end or _now()
    start = start or (end - timedelta(hours=1))
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    if end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    if end <= start:
        raise HTTPException(status_code=422, detail="end must be after start")
    if end - start > timedelta(days=31):
        raise HTTPException(status_code=422, detail="Query range is limited to 31 days")
    return start, end


@app.post("/v1/query")
async def query_logs(body: QueryRequest, tenant_id: str = Depends(require_tenant)) -> dict:
    await enforce_rate_limit(tenant_id, cost=5.0)
    start, end = _range(body.start, body.end)
    try:
        node = parse_dsl(body.dsl)
        sql, params = compile_query(node, tenant_id, start, end, body.limit)
    except DSLError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    result = await clickhouse_query(sql, params)
    rows = []
    for row in result.result_rows:
        rows.append({
            "tenant_id": str(row[0]),
            "ts": row[1].isoformat() if hasattr(row[1], "isoformat") else str(row[1]),
            "level": row[2],
            "service": row[3],
            "message": row[4],
            "fields": dict(row[5] or {}),
            "trace_id": row[6],
            "event_id": str(row[7]),
        })
    return {"count": len(rows), "rows": rows}


@app.get("/v1/stats/timeseries")
async def stats_timeseries(
    minutes: int = Query(default=60, ge=1, le=1440),
    tenant_id: str = Depends(require_tenant),
) -> dict:
    await enforce_rate_limit(tenant_id, cost=2.0)
    end = _now()
    start = end - timedelta(minutes=minutes)
    sql = (
        "SELECT minute, level, sum(cnt) AS total FROM logs_per_minute"
        " WHERE tenant_id = {tenant_id:UUID}"
        " AND minute >= {start:DateTime64(3)} AND minute < {end:DateTime64(3)}"
        " GROUP BY minute, level ORDER BY minute"
    )
    result = await clickhouse_query(sql, {"tenant_id": tenant_id, "start": start, "end": end})
    points = [
        {"minute": r[0].isoformat(), "level": r[1], "count": int(r[2])}
        for r in result.result_rows
    ]
    return {"points": points}


@app.get("/v1/stats/summary")
async def stats_summary(
    minutes: int = Query(default=60, ge=1, le=1440),
    tenant_id: str = Depends(require_tenant),
) -> dict:
    await enforce_rate_limit(tenant_id, cost=2.0)
    end = _now()
    start = end - timedelta(minutes=minutes)
    params = {"tenant_id": tenant_id, "start": start, "end": end}
    totals = await clickhouse_query(
        "SELECT sum(cnt), sumIf(cnt, level IN ('ERROR', 'FATAL')) FROM logs_per_minute"
        " WHERE tenant_id = {tenant_id:UUID}"
        " AND minute >= {start:DateTime64(3)} AND minute < {end:DateTime64(3)}",
        params,
    )
    top = await clickhouse_query(
        "SELECT service, sum(cnt) AS total FROM logs_per_minute"
        " WHERE tenant_id = {tenant_id:UUID}"
        " AND minute >= {start:DateTime64(3)} AND minute < {end:DateTime64(3)}"
        " GROUP BY service ORDER BY total DESC LIMIT 5",
        params,
    )
    total, errors = (totals.result_rows[0] if totals.result_rows else (0, 0))
    total, errors = int(total or 0), int(errors or 0)
    return {
        "total": total,
        "errors": errors,
        "error_rate": (errors / total) if total else 0.0,
        "top_services": [{"service": r[0], "count": int(r[1])} for r in top.result_rows],
    }


# ---------------------------------------------------------------------------
# Alert rules + fired alerts (PostgreSQL, tenant-scoped by RLS)
# ---------------------------------------------------------------------------

def _rule_row(row) -> dict:
    channels = row["channels"]
    if isinstance(channels, str):
        try:
            channels = json.loads(channels)
        except ValueError:
            channels = {}
    return {
        "id": str(row["id"]),
        "tenant_id": str(row["tenant_id"]),
        "name": row["name"],
        "dsl": row["dsl"],
        "rule_type": row["rule_type"],
        "threshold_value": float(row["threshold_value"]),
        "window_minutes": int(row["window_minutes"]),
        "min_count": int(row["min_count"]),
        "channels": channels,
        "enabled": bool(row["enabled"]),
    }


@app.post("/v1/alert-rules", status_code=201)
async def create_alert_rule(body: AlertRuleIn, tenant_id: str = Depends(require_tenant)) -> dict:
    try:
        parse_dsl(body.dsl)
    except DSLError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    rule_id = str(uuid.uuid4())
    async with tenant_conn(tenant_id) as conn:
        row = await conn.fetchrow(
            "INSERT INTO alert_rules (id, tenant_id, name, dsl, rule_type, threshold_value,"
            " window_minutes, min_count, channels, enabled)"
            " VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10) RETURNING *",
            rule_id, tenant_id, body.name, body.dsl, body.rule_type,
            body.threshold_value, body.window_minutes, body.min_count,
            json.dumps(body.channels), body.enabled,
        )
    return _rule_row(row)


@app.get("/v1/alert-rules")
async def list_alert_rules(tenant_id: str = Depends(require_tenant)) -> dict:
    async with tenant_conn(tenant_id) as conn:
        rows = await conn.fetch("SELECT * FROM alert_rules ORDER BY created_at DESC")
    return {"rules": [_rule_row(r) for r in rows]}


@app.delete("/v1/alert-rules/{rule_id}", status_code=204)
async def delete_alert_rule(rule_id: str, tenant_id: str = Depends(require_tenant)) -> Response:
    async with tenant_conn(tenant_id) as conn:
        result = await conn.execute("DELETE FROM alert_rules WHERE id = $1", rule_id)
    if result.endswith(" 0"):
        raise HTTPException(status_code=404, detail="Rule not found")
    return Response(status_code=204)


@app.get("/v1/alerts")
async def list_alerts(tenant_id: str = Depends(require_tenant)) -> dict:
    async with tenant_conn(tenant_id) as conn:
        rows = await conn.fetch(
            "SELECT id, rule_id, fingerprint, status, payload, created_at"
            " FROM alert_events ORDER BY created_at DESC LIMIT 100"
        )
    return {"alerts": [{
        "id": str(r["id"]), "rule_id": str(r["rule_id"]),
        "fingerprint": r["fingerprint"], "status": r["status"],
        "payload": r["payload"], "created_at": r["created_at"].isoformat(),
    } for r in rows]}


# ---------------------------------------------------------------------------
# Live tail over WebSocket, backed by Redis Pub/Sub
# ---------------------------------------------------------------------------

@app.websocket("/ws/live")
async def live_tail(websocket: WebSocket) -> None:
    api_key = websocket.query_params.get("api_key")
    dsl_text = websocket.query_params.get("dsl", "")
    try:
        tenant_id = await authenticate_api_key(api_key)
        node = parse_dsl(dsl_text)
    except HTTPException:
        await websocket.close(code=4401)
        return
    except DSLError:
        await websocket.close(code=4422)
        return

    await websocket.accept()
    pubsub = get_redis().pubsub()
    await pubsub.subscribe(f"logs:{tenant_id}")
    try:
        while True:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message is None:
                await websocket.send_json({"type": "ping"})
                continue
            try:
                event = json.loads(message["data"])
            except (ValueError, TypeError):
                continue
            if evaluate(node, event):
                await websocket.send_json({"type": "log", "event": event})
    except WebSocketDisconnect:
        pass
    finally:
        await pubsub.unsubscribe(f"logs:{tenant_id}")
        await pubsub.close()
