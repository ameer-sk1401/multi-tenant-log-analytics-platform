-- ClickHouse schema: MergeTree log storage with monthly partitions,
-- TTL retention, and materialized views that pre-aggregate per-minute
-- metrics so dashboard queries scan aggregates instead of raw rows.

CREATE DATABASE IF NOT EXISTS logs_db;

CREATE TABLE IF NOT EXISTS logs_db.logs
(
    tenant_id UUID,
    ts DateTime64(3),
    level LowCardinality(String),
    service LowCardinality(String),
    message String,
    fields Map(String, String),
    trace_id String,
    event_id UUID
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (tenant_id, service, level, ts)
TTL ts + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS logs_db.logs_per_minute
(
    tenant_id UUID,
    minute DateTime,
    service LowCardinality(String),
    level LowCardinality(String),
    cnt UInt64
)
ENGINE = SummingMergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (tenant_id, minute, service, level)
TTL minute + INTERVAL 90 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS logs_db.logs_per_minute_mv
TO logs_db.logs_per_minute
AS
SELECT
    tenant_id,
    toStartOfMinute(ts) AS minute,
    service,
    level,
    count() AS cnt
FROM logs_db.logs
GROUP BY tenant_id, minute, service, level;

CREATE TABLE IF NOT EXISTS logs_db.logs_per_hour
(
    tenant_id UUID,
    hour DateTime,
    service LowCardinality(String),
    level LowCardinality(String),
    cnt UInt64
)
ENGINE = SummingMergeTree
PARTITION BY toYYYYMM(hour)
ORDER BY (tenant_id, hour, service, level)
TTL hour + INTERVAL 365 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS logs_db.logs_per_hour_mv
TO logs_db.logs_per_hour
AS
SELECT
    tenant_id,
    toStartOfHour(ts) AS hour,
    service,
    level,
    count() AS cnt
FROM logs_db.logs
GROUP BY tenant_id, hour, service, level;
