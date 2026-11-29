from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # PostgreSQL (app connects as non-superuser app_user so RLS applies)
    postgres_dsn: str = "postgresql://app_user:app_password@postgres:5432/logdb"

    # Redis
    redis_url: str = "redis://redis:6379/0"

    # Kafka
    kafka_bootstrap: str = "kafka:9092"
    kafka_topic: str = "logs.raw"
    kafka_dlq_topic: str = "logs.dlq"
    kafka_consumer_group: str = "log-consumer"

    # ClickHouse
    clickhouse_host: str = "clickhouse"
    clickhouse_port: int = 8123
    clickhouse_user: str = "default"
    clickhouse_password: str = "clickhouse_password"
    clickhouse_db: str = "logs_db"

    # Auth / admin
    admin_token: str = "change-me-admin-token"

    # Per-tenant rate limiting (token bucket)
    rate_limit_capacity: float = 2000.0
    rate_limit_refill_per_sec: float = 500.0

    # Consumer batching / backpressure
    consumer_batch_size: int = 1000
    consumer_batch_timeout_ms: int = 500
    consumer_queue_max: int = 5000

    # Alert notifications (optional; per-rule channels override these)
    slack_webhook_url: str = ""
    smtp_host: str = ""
    smtp_port: int = 587
    smtp_user: str = ""
    smtp_password: str = ""
    smtp_from: str = "alerts@example.com"
    alert_email_to: str = ""


@lru_cache
def get_settings() -> Settings:
    return Settings()
