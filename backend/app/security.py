"""API-key auth and per-tenant Redis token-bucket rate limiting."""
from __future__ import annotations

import hashlib
import secrets
import time

from fastapi import HTTPException, Request

from .config import get_settings
from .db import get_pg_pool, get_redis

settings = get_settings()

# Atomic token bucket: refill + consume happen in one Lua script so
# concurrent requests cannot race past the limit.
TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local now = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local refill = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local bucket = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(bucket[1])
local ts = tonumber(bucket[2])
if tokens == nil then tokens = capacity end
if ts == nil then ts = now end
tokens = math.min(capacity, tokens + (now - ts) * refill)
local allowed = 0
local retry = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry = (cost - tokens) / refill
end
redis.call('HMSET', key, 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('EXPIRE', key, 3600)
return {allowed, tostring(tokens), tostring(retry)}
"""


def hash_api_key(api_key: str) -> str:
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()


def generate_api_key() -> str:
    return "log_" + secrets.token_urlsafe(32)


async def authenticate_api_key(api_key: str | None) -> str:
    """Resolve an API key to its tenant_id or raise 401."""
    if not api_key:
        raise HTTPException(status_code=401, detail="Missing X-API-Key header")
    pool = await get_pg_pool()
    tenant_id = await pool.fetchval(
        "SELECT get_tenant_by_api_key_hash($1)", hash_api_key(api_key)
    )
    if tenant_id is None:
        raise HTTPException(status_code=401, detail="Invalid API key")
    return str(tenant_id)


async def require_tenant(request: Request) -> str:
    return await authenticate_api_key(request.headers.get("x-api-key"))


async def enforce_rate_limit(tenant_id: str, cost: float = 1.0) -> None:
    redis = get_redis()
    allowed, _remaining, retry_after = await redis.eval(
        TOKEN_BUCKET_LUA,
        1,
        f"rl:{tenant_id}",
        str(time.time()),
        str(settings.rate_limit_capacity),
        str(settings.rate_limit_refill_per_sec),
        str(cost),
    )
    if int(allowed) != 1:
        raise HTTPException(
            status_code=429,
            detail="Rate limit exceeded for this tenant",
            headers={"Retry-After": str(max(1, int(float(retry_after)) + 1))},
        )
