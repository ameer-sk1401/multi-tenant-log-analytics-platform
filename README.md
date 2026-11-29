# Multi-Tenant Log Analytics & Alerting Platform

**Python · FastAPI · Kafka · ClickHouse · PostgreSQL · Redis · React · Docker · Kubernetes**

A multi-tenant log platform you can run end to end: services send structured
logs over HTTP, events stream through Kafka into ClickHouse for fast
analytics, a React dashboard provides search and live tail, and an alerting
engine watches for error spikes and anomalies and notifies Slack or email.

If you are seeing this repo for the first time, start with
[Why this project exists](#why-this-project-exists), then jump to the
[5-minute quick start](#5-minute-quick-start-docker-compose). Everything
else — detailed installation, local development, Kubernetes, the full API,
configuration, scaling, and troubleshooting — is documented below.

---

## Why this project exists

Every growing system hits the same logging problems:

1. **Logs are scattered.** Each service writes to its own files or console,
   so answering "what broke in the last hour?" means grepping many machines.
2. **Search does not scale.** Scanning raw log files gets slower as volume
   grows, and dashboards that aggregate raw rows on every page load time out.
3. **Multi-tenancy is easy to get wrong.** If several teams or customers
   share one platform, one tenant must never see another tenant's logs,
   rules, or alerts — and one noisy tenant must not starve the rest.
4. **Alerting is noisy or missing.** Fixed thresholds alone either fire too
   often or miss slow-building anomalies, and duplicate alerts train people
   to ignore them.
5. **Debugging needs a live view.** During an incident you want to watch
   matching logs stream in real time, not refresh a search page.

This project solves those problems in one small, readable codebase:

- A single ingestion API accepts structured logs from any service.
- Kafka absorbs bursts and decouples producers from storage.
- ClickHouse stores logs in a columnar format built for analytics, with
  pre-aggregated materialized views so dashboards stay fast.
- PostgreSQL row-level security, hashed API keys, tenant-scoped queries,
  and per-tenant rate limits enforce isolation between tenants.
- A query DSL makes log search expressive without exposing raw SQL.
- Redis Pub/Sub + WebSockets power a live tail in the dashboard.
- Celery evaluates threshold and anomaly (rolling z-score) alert rules,
  deduplicates them, and delivers to Slack/email with retries.

It is also a learning-friendly reference for how these pieces fit together
in a real streaming system: tenant-keyed Kafka partitioning, batched
consumers with backpressure, MergeTree storage design, RLS, token-bucket
rate limiting, and injection-safe query compilation.

## What it does

| Capability | How it works |
| --- | --- |
| Log ingestion | `POST /v1/ingest` validates batches (up to 1,000 events) and produces them to Kafka keyed by `tenant_id` |
| Stream processing | An aiokafka consumer batches events, bulk-inserts into ClickHouse, commits offsets only after success, and sends poison messages to a dead-letter topic |
| Backpressure | A bounded queue plus Kafka pause/resume keeps memory flat during bursts instead of dropping data |
| Fast analytics | ClickHouse MergeTree storage with monthly partitions, TTL retention, and per-minute/per-hour materialized views |
| Tenant isolation | SHA-256-hashed API keys, PostgreSQL RLS, tenant-forced ClickHouse queries, Redis token-bucket rate limits |
| Log search | A small DSL (`level:ERROR AND service:api`) compiled to parameterized SQL — user input can never inject SQL |
| Live tail | Consumer publishes to Redis Pub/Sub; the API streams DSL-filtered events to the browser over WebSockets |
| Alerting | Threshold and rolling z-score anomaly rules, fingerprint deduplication, Slack/email delivery with exponential-backoff retries |
| Dashboard | React + TypeScript UI for volume charts, search, live tail, sample-log generation, and alert-rule management |
| Deployment | One-command Docker Compose stack and Kubernetes (kustomize) manifests with HPAs |

## Architecture

```mermaid
flowchart LR
    Client[Tenant services] -->|POST /v1/ingest| API[FastAPI]
    API -->|key = tenant_id| Kafka[(Kafka logs.raw)]
    Kafka --> Consumer[aiokafka consumer<br/>batched + backpressure]
    Consumer --> CH[(ClickHouse<br/>MergeTree + MVs)]
    Consumer -->|publish| Redis[(Redis Pub/Sub)]
    API --> PG[(PostgreSQL<br/>tenants, keys, rules + RLS)]
    API -->|token bucket| Redis
    UI[React dashboard] --> API
    UI -->|WebSocket live tail| API
    Beat[Celery Beat] --> Worker[Alert worker<br/>threshold + z-score]
    Worker --> CH
    Worker --> Slack[Slack / Email]
```

| Component | Technology | Responsibility | Local port |
| --- | --- | --- | --- |
| API | FastAPI (Python) | Auth, rate limiting, ingestion, query, stats, alert rules, WebSocket live tail | 8000 |
| Consumer | aiokafka | Kafka → ClickHouse batching, backpressure, DLQ, live-tail publishing | — |
| Alert worker | Celery + Beat | Evaluates rules every minute, dedupes, sends Slack/email | — |
| Message bus | Kafka (KRaft) | `logs.raw` (12 partitions) and `logs.dlq` topics | 9092 |
| Analytics store | ClickHouse | Raw logs + per-minute/hour aggregates | 8123 / 9000 |
| Control plane | PostgreSQL | Tenants, API keys, alert rules/events, RLS | 5432 |
| Cache / bus | Redis | Token-bucket rate limits, Pub/Sub, Celery broker | 6379 |
| Dashboard | React + NGINX | Search, charts, live tail, rule management | 8080 |

### How data flows

**Ingestion.** A tenant sends a batch to `POST /v1/ingest` with its API key.
The API resolves the key to a tenant, charges the tenant's token bucket,
and produces each event to Kafka with the tenant ID as the message key, so
a tenant's events stay ordered within a partition. The consumer collects
messages into batches (1,000 events or 500 ms by default), inserts them
into ClickHouse in one bulk write, publishes them to Redis for live tail,
and only then commits Kafka offsets — a crash replays the batch instead of
losing it (at-least-once delivery). Messages that fail to parse go to the
`logs.dlq` topic so one bad event cannot block the pipeline.

**Search and dashboards.** `POST /v1/query` parses the DSL into an AST and
compiles it to ClickHouse SQL with bound parameters, always forcing
`tenant_id = <caller>` and a bounded time range. Dashboard stats
(`/v1/stats/summary`, `/v1/stats/timeseries`) read the per-minute
materialized-view table, not raw logs, which is what keeps them fast as
raw volume grows.

**Live tail.** The browser opens `WS /ws/live` with an API key and optional
DSL. The API subscribes to the tenant's Redis channel and forwards only
events that match the DSL, evaluated in Python against the same AST.

**Alerting.** Celery Beat triggers evaluation every minute. Threshold rules
count matching logs in a window; anomaly rules compare the current minute
against a rolling z-score baseline of the previous 60 minutes (with a
minimum-count guard so tiny volumes do not page anyone). Each firing is
fingerprinted by tenant + rule + time bucket and claimed atomically in
Redis, so repeats inside one window produce exactly one alert. Delivery to
Slack and email retries with exponential backoff.

### Why these technologies

- **Kafka** — durable buffering between producers and storage; partitioning
  by tenant gives ordering per tenant and a natural scaling knob (consumer
  replicas up to the partition count).
- **ClickHouse** — columnar storage compresses logs well and aggregates
  fast; MergeTree partitioning + TTL handles retention, and materialized
  views move aggregation cost to write time.
- **PostgreSQL with RLS** — tenant isolation enforced by the database
  itself, not just application code; the app connects as a non-superuser
  and sets the tenant context per transaction.
- **Redis** — one dependency covers atomic rate limiting (Lua token
  bucket), live-tail fan-out (Pub/Sub), and the Celery broker.
- **FastAPI + aiokafka** — fully async request and consumer paths, so I/O
  waits do not block ingestion.
- **Celery Beat** — simple, reliable periodic evaluation without building
  a custom scheduler.

## Repository structure

```text
.
├── backend/
│   ├── app/
│   │   ├── main.py         FastAPI: ingest, query, stats, rules, WebSocket
│   │   ├── consumer.py     Kafka -> ClickHouse (batching, backpressure, DLQ)
│   │   ├── dsl.py          Query DSL parser, SQL compiler, evaluator
│   │   ├── celery_app.py   Alert evaluation + Slack/email delivery
│   │   ├── alerting.py     Z-score + fingerprint logic (unit-tested)
│   │   ├── security.py     API-key auth + Redis token-bucket limiter
│   │   ├── db.py           PostgreSQL / ClickHouse / Redis clients
│   │   ├── config.py       Environment-based settings
│   │   └── schemas.py      Request/response models
│   ├── tests/              Unit tests (stdlib unittest, no infra needed)
│   ├── Dockerfile
│   └── requirements.txt
├── frontend/               React + TypeScript dashboard (Vite + NGINX)
├── db/
│   ├── postgres/init.sql   Tenants, keys, rules, RLS policies
│   └── clickhouse/init.sql MergeTree tables, TTL, materialized views
├── k8s/                    Kustomize manifests (data, apps, ingress, HPAs)
├── scripts/
│   ├── seed_demo.py        Create a demo tenant + sample logs + rule
│   └── load_test.py        Measure sustained ingestion throughput
├── docker-compose.yml      Full local stack
├── .env.example            Copy to .env and set secrets
└── Makefile                up / down / logs / seed / test / load shortcuts
```

## Prerequisites

- **Docker** with Compose v2 (`docker compose version`) — required for the
  quick start.
- **Python 3.10+** — only for the seed/load scripts and unit tests (both
  are standard-library only).
- **Node.js 20+** — only if you develop the frontend outside Docker.
- Free local ports: 5432, 6379, 8000, 8080, 8123, 9000, 9092.
- A few GB of free RAM and disk for the data services.

## 5-minute quick start (Docker Compose)

```bash
# 1. Get the code and enter the project
git clone <your-repo-url>
cd multi-tenant-log-analytics-platform

# 2. Configure secrets (change the values in .env)
cp .env.example .env

# 3. Build and start everything
docker compose up --build -d

# 4. Create a demo tenant, sample logs, and an alert rule
python3 scripts/seed_demo.py
```

The seed script prints an API key (shown once — only its hash is stored).
Open <http://localhost:8080>, paste the key, and you should see volume
charts and sample logs. Click **Send 200 sample logs** to generate more,
try a search like `level:ERROR`, and toggle **Live tail** to watch events
stream in.

Verify the stack is healthy at any time:

```bash
curl http://localhost:8000/health
docker compose ps
docker compose logs -f api consumer
```

Stop the stack with `docker compose down`. Add `-v` only if you also want
to delete all stored data.

## Detailed installation

### Option A: Docker Compose (recommended)

1. **Set secrets.** Copy `.env.example` to `.env` and change
   `POSTGRES_PASSWORD`, `CLICKHOUSE_PASSWORD`, and `ADMIN_TOKEN`. The
   database application user (`app_user`) password is defined in
   `db/postgres/init.sql` and must match `POSTGRES_DSN` in
   `docker-compose.yml` — change both together if you change it. Optional
   `SLACK_WEBHOOK_URL` / `SMTP_*` settings enable alert delivery.
2. **Start the stack.** `docker compose up --build -d` builds the API and
   frontend images and starts PostgreSQL, Redis, ClickHouse, Kafka, a
   one-shot `kafka-init` job that creates the topics, the API, two
   consumer replicas, the Celery worker and beat scheduler, and the
   frontend. Database schemas are applied automatically on first start
   from `db/postgres/init.sql` and `db/clickhouse/init.sql`.
3. **Check health.** `curl http://localhost:8000/health` should report
   `"status": "ok"`. If a dependency shows an error, check
   `docker compose logs <service>`.
4. **Seed demo data.** `python3 scripts/seed_demo.py` creates a tenant via
   the admin endpoint, ingests 500 sample events, and adds an alert rule.
   If you changed `ADMIN_TOKEN`, run it as
   `ADMIN_TOKEN=<your-token> python3 scripts/seed_demo.py`.
5. **Use it.** Dashboard at <http://localhost:8080>, API at
   <http://localhost:8000>. Interactive API docs are at
   <http://localhost:8000/docs>.

### Option B: Local development (backend/frontend on your machine)

Run only the infrastructure in Docker, then run the app processes locally:

```bash
docker compose up -d postgres redis clickhouse kafka kafka-init
```

Kafka advertises itself as `kafka:9092`, so host processes need that name
to resolve. Add `127.0.0.1 kafka` to your hosts file
(`/etc/hosts` on macOS/Linux), then:

```bash
cd backend
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

export POSTGRES_DSN=postgresql://app_user:app_password@localhost:5432/logdb
export REDIS_URL=redis://localhost:6379/0
export KAFKA_BOOTSTRAP=kafka:9092
export CLICKHOUSE_HOST=localhost
export ADMIN_TOKEN=change-me-admin-token

uvicorn app.main:app --reload --port 8000      # terminal 1: API
python -m app.consumer                          # terminal 2: consumer
celery -A app.celery_app worker --loglevel=info # terminal 3: alerts
celery -A app.celery_app beat --loglevel=info --schedule=/tmp/celerybeat-schedule
```

Frontend development server (proxies `/api` and `/ws` to port 8000):

```bash
cd frontend
npm install
npm run dev   # http://localhost:5173
```

### Option C: Kubernetes

```bash
docker build -t log-analytics-api:latest ./backend
docker build -t log-analytics-frontend:latest ./frontend
# kind/minikube: load the images into the cluster
kind load docker-image log-analytics-api:latest log-analytics-frontend:latest

kubectl apply -k k8s/
kubectl -n log-analytics create secret generic app-secrets \
  --from-literal=ADMIN_TOKEN='...' \
  --from-literal=CLICKHOUSE_PASSWORD='...' \
  --from-literal=SLACK_WEBHOOK_URL='...' \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n log-analytics rollout restart deploy/api deploy/consumer
kubectl -n log-analytics get pods
```

The manifests include HPAs for the API (2–10 replicas) and consumer
(2–12, matching the 12 topic partitions), plus an NGINX ingress at
`logs.example.com` — change the host and add TLS before real use. The
bundled data services are single-replica StatefulSets meant for
evaluation; for production, use managed HA PostgreSQL/Redis/Kafka/
ClickHouse or their operators.

## Using the platform

### Create a tenant and API key

```bash
curl -X POST http://localhost:8000/v1/admin/tenants \
  -H "X-Admin-Token: $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name": "My Team"}'
# -> {"tenant_id": "...", "name": "My Team", "api_key": "log_..."}
```

Store the key safely; it is returned only once. Send it as the
`X-API-Key` header on every other request.

### Ingest logs

Each event has `level`, `service`, and `message`, plus optional `ts`
(defaults to now), structured `fields`, and `trace_id`:

```bash
curl -X POST http://localhost:8000/v1/ingest \
  -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" \
  -d '{"events":[
        {"level":"ERROR","service":"api","message":"timeout calling db",
         "fields":{"region":"us-east"},"trace_id":"abc123"},
        {"level":"INFO","service":"checkout","message":"payment processed"}
      ]}'
# -> {"accepted": 2}
```

Batches may contain up to 1,000 events. A tenant that exceeds its rate
limit receives `429` with a `Retry-After` header.

### Search with the DSL

```bash
curl -X POST http://localhost:8000/v1/query \
  -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" \
  -d '{"dsl":"level:ERROR AND service:api AND message~\"timeout\"","limit":50}'
```

| Syntax | Meaning |
| --- | --- |
| `level:ERROR` | Equality (`level`, `service`, `trace_id`) |
| `level!=INFO` | Inequality |
| `message~"timeout"` | Case-insensitive contains |
| `fields.region:us-east` | Structured field lookup |
| `ts > now()-1h` | Relative time (`s`, `m`, `h`, `d`); ISO-8601 also works |
| `a AND b`, `a OR b`, `(a OR b) AND c` | Boolean logic |

Queries default to the last hour; pass `start`/`end` (ISO-8601, max
31-day range) and `limit` (max 1,000) to change that. An empty DSL matches
all logs in range. Field names and operators are allowlisted and every
value is a bound parameter, so DSL input cannot inject SQL.

### Dashboard stats

```bash
curl -H "X-API-Key: $API_KEY" "http://localhost:8000/v1/stats/summary?minutes=60"
curl -H "X-API-Key: $API_KEY" "http://localhost:8000/v1/stats/timeseries?minutes=60"
```

### Live tail

The dashboard's **Live tail** button streams events matching the current
DSL. Programmatically, connect a WebSocket to
`ws://localhost:8000/ws/live?api_key=<key>&dsl=level:ERROR` and read
`{"type":"log","event":{...}}` messages (periodic `{"type":"ping"}`
messages keep the connection warm).

### Alert rules

Threshold rule — fire when more than 50 errors arrive in 5 minutes:

```bash
curl -X POST http://localhost:8000/v1/alert-rules \
  -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" \
  -d '{"name":"Error spike","dsl":"level:ERROR","rule_type":"threshold",
       "threshold_value":50,"window_minutes":5,
       "channels":{"slack_webhook":"https://hooks.slack.com/...","email":"oncall@example.com"}}'
```

Anomaly rule — fire when the current minute's volume is a z-score of 3+
above the previous hour (and at least 10 events):

```bash
curl -X POST http://localhost:8000/v1/alert-rules \
  -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" \
  -d '{"name":"Volume anomaly","dsl":"level:ERROR","rule_type":"anomaly",
       "threshold_value":3,"min_count":10}'
```

Rules without per-rule channels fall back to the `SLACK_WEBHOOK_URL` and
`ALERT_EMAIL_TO` environment settings. List rules with
`GET /v1/alert-rules`, delete with `DELETE /v1/alert-rules/{id}`, and see
fired alerts with `GET /v1/alerts`.

## API reference

| Method | Path | Auth | Description |
| --- | --- | --- | --- |
| GET | `/health` | — | Dependency health (PostgreSQL, Redis, ClickHouse, Kafka) |
| POST | `/v1/admin/tenants` | `X-Admin-Token` | Create tenant + API key (key shown once) |
| POST | `/v1/ingest` | API key | Ingest a batch of log events (202) |
| POST | `/v1/query` | API key | Search logs with the DSL |
| GET | `/v1/stats/summary` | API key | Totals, error rate, top services |
| GET | `/v1/stats/timeseries` | API key | Per-minute volume by level |
| POST | `/v1/alert-rules` | API key | Create an alert rule |
| GET | `/v1/alert-rules` | API key | List alert rules |
| DELETE | `/v1/alert-rules/{id}` | API key | Delete an alert rule |
| GET | `/v1/alerts` | API key | Recently fired alerts |
| WS | `/ws/live` | `api_key` query param | Live tail stream |

## Configuration

All settings are environment variables (see `backend/app/config.py`).
Compose reads `.env` for secrets; Kubernetes uses the `app-config`
ConfigMap and `app-secrets` Secret.

| Variable | Purpose | Default |
| --- | --- | --- |
| `POSTGRES_DSN` | App DB connection (RLS-enforced user) | `postgresql://app_user:app_password@postgres:5432/logdb` |
| `REDIS_URL` | Rate limits, Pub/Sub, Celery broker | `redis://redis:6379/0` |
| `KAFKA_BOOTSTRAP` | Kafka brokers | `kafka:9092` |
| `KAFKA_TOPIC` / `KAFKA_DLQ_TOPIC` | Log and dead-letter topics | `logs.raw` / `logs.dlq` |
| `KAFKA_CONSUMER_GROUP` | Consumer group | `log-consumer` |
| `CLICKHOUSE_HOST` / `CLICKHOUSE_PORT` | ClickHouse HTTP endpoint | `clickhouse` / `8123` |
| `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` / `CLICKHOUSE_DB` | ClickHouse auth | `default` / from `.env` / `logs_db` |
| `ADMIN_TOKEN` | Guards tenant creation | from `.env` |
| `RATE_LIMIT_CAPACITY` | Token-bucket burst size per tenant | `2000` |
| `RATE_LIMIT_REFILL_PER_SEC` | Sustained events/sec per tenant | `500` |
| `CONSUMER_BATCH_SIZE` | Max events per ClickHouse insert | `1000` |
| `CONSUMER_BATCH_TIMEOUT_MS` | Max wait to fill a batch | `500` |
| `CONSUMER_QUEUE_MAX` | Backpressure queue bound | `5000` |
| `SLACK_WEBHOOK_URL` | Default Slack alert target | unset |
| `SMTP_HOST` / `SMTP_PORT` / `SMTP_USER` / `SMTP_PASSWORD` / `SMTP_FROM` | Email alert delivery | unset / `587` |
| `ALERT_EMAIL_TO` | Default email alert target | unset |

## Testing

```bash
cd backend && python3 -m unittest discover -s tests -v
cd frontend && npm ci && npm run build
```

The 15 unit tests cover DSL parsing/compilation (including SQL-injection
safety and tenant scoping), live-tail evaluation, z-score anomaly logic,
and alert fingerprint deduplication. They need no infrastructure. GitHub
Actions (`.github/workflows/ci.yml`) runs the backend tests, validates
the YAML manifests, and builds the frontend on every push and pull
request.

## Load testing and scaling

Throughput depends on hardware and settings — measure on your deployment
before quoting numbers:

```bash
API_KEY=log_... python3 scripts/load_test.py --rate 5000 --duration 120 --batch 200
```

- Raise `RATE_LIMIT_CAPACITY` / `RATE_LIMIT_REFILL_PER_SEC` for load tests;
  the defaults throttle one tenant to ~500 events/sec.
- Watch consumer lag while testing (`kafka-consumer-groups.sh
  --bootstrap-server localhost:9092 --describe --group log-consumer`).
  Report the sustained rate at near-zero lag, not just the API accept rate.
- Scale ingestion by adding Kafka partitions and consumer replicas (up to
  the partition count), and increase `CONSUMER_BATCH_SIZE` for larger
  ClickHouse inserts.
- Scale the API horizontally (it is stateless; Kubernetes HPA included).
- Give ClickHouse real CPU/RAM/SSD. Dashboard speed comes from the
  materialized views; keep raw-log queries time-bounded. For very large
  volumes, move to a sharded/replicated ClickHouse cluster and a
  multi-broker Kafka cluster.

## Troubleshooting

| Symptom | Likely cause and fix |
| --- | --- |
| `/health` shows `degraded` | A dependency is down; check `docker compose logs <service>` and `docker compose ps` |
| `401 Invalid API key` | Wrong/old key, or the key belongs to a different stack (volumes were reset). Re-run the seed script |
| `429 Rate limit exceeded` | Tenant token bucket empty; slow down or raise `RATE_LIMIT_*` |
| Logs ingested but not searchable | Consumer lag or ClickHouse still starting; check `docker compose logs consumer` and wait a few seconds |
| Dashboard shows no data | API key not pasted, or no logs in the last hour; click **Send 200 sample logs** |
| Local backend cannot reach Kafka | Add `127.0.0.1 kafka` to your hosts file (Kafka advertises `kafka:9092`) |
| Port already in use | Another process owns 8000/8080/etc.; stop it or change the Compose port mapping |
| Alerts never fire | Beat/worker not running, rule disabled, or no Slack/email configured; check `docker compose logs celery-worker celery-beat` and `GET /v1/alerts` |
| Need a clean slate | `docker compose down -v` deletes all data, then start again (destructive) |

## Security notes

- Change every default secret before deploying anywhere reachable.
- API keys are shown once and stored as SHA-256 hashes; revoke a key by
  setting `revoked_at` on its `api_keys` row.
- Tenant isolation is enforced in three places: RLS in PostgreSQL,
  forced `tenant_id` in every ClickHouse query, and per-tenant Redis
  rate-limit keys. The app connects to PostgreSQL as a non-superuser so
  RLS actually applies.
- Put the API and dashboard behind TLS and restrict CORS origins in
  `backend/app/main.py` (the demo allows all origins).
- Compose publishes data-service ports for local development; do not
  expose PostgreSQL/Redis/Kafka/ClickHouse publicly in production.

## Limitations and roadmap

- Delivery is at-least-once: a consumer crash after insert but before
  offset commit can replay a batch, so duplicates are possible. Exact
  deduplication (for example ReplacingMergeTree on `event_id`) is a
  natural next step.
- The bundled Compose/Kubernetes data services are single-node for
  evaluation, not high availability.
- Auth is API-key based with a single admin token; user accounts, RBAC,
  and key-rotation UI are not included.
- Retention is fixed by TTL (30 days raw, 90 days per-minute, 365 days
  per-hour); per-tenant retention policies are future work.
- Anomaly detection uses total tenant volume per minute; per-service
  baselines would reduce false positives further.
- No license file is included yet — add one before publishing if you want
  others to reuse the code.

## Contributing

Issues and pull requests are welcome. Please run the unit tests and the
frontend build before submitting, and keep the DSL's
parameterized-SQL guarantee intact: new fields or operators must go
through the allowlist in `backend/app/dsl.py` with tests.
