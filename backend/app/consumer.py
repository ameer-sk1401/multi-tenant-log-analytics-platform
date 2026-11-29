"""Kafka -> ClickHouse consumer.

Design points:
- Tenant-keyed partitioning: the producer keys by tenant_id, so one
  tenant's events land on one partition and stay ordered.
- Batched async consumption: messages collect into batches (size or time
  bound) and insert into ClickHouse in one call, which is how ClickHouse
  wants to be written.
- Backpressure: a bounded in-memory queue sits between polling and
  inserting. When it fills past the high watermark the consumer pauses its
  partitions instead of buffering unboundedly or dropping data; it resumes
  once the queue drains.
- Offsets commit only after a successful insert, so a crash replays the
  batch instead of losing it. Unparseable messages go to the DLQ topic.
"""
from __future__ import annotations

import asyncio
import json
import logging
import signal
from datetime import datetime, timezone
from uuid import UUID

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from .config import get_settings
from .db import get_clickhouse, get_redis

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("consumer")
settings = get_settings()

COLUMNS = ["tenant_id", "ts", "level", "service", "message", "fields", "trace_id", "event_id"]


def parse_event(raw: bytes) -> dict:
    event = json.loads(raw.decode("utf-8"))
    ts = datetime.fromisoformat(str(event["ts"]).replace("Z", "+00:00"))
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return {
        "tenant_id": UUID(str(event["tenant_id"])),
        "ts": ts,
        "level": str(event.get("level", "INFO")).upper()[:16],
        "service": str(event["service"])[:128],
        "message": str(event["message"])[:8192],
        "fields": {str(k): str(v) for k, v in (event.get("fields") or {}).items()},
        "trace_id": str(event.get("trace_id", ""))[:128],
        "event_id": UUID(str(event["event_id"])),
    }


async def insert_batch(events: list[dict]) -> None:
    rows = [[e[c] for c in COLUMNS] for e in events]
    client = get_clickhouse()
    await asyncio.to_thread(client.insert, "logs", rows, column_names=COLUMNS)
    redis = get_redis()
    pipe = redis.pipeline()
    for e in events:
        payload = {
            "tenant_id": str(e["tenant_id"]),
            "event_id": str(e["event_id"]),
            "ts": e["ts"].isoformat(),
            "level": e["level"],
            "service": e["service"],
            "message": e["message"],
            "fields": e["fields"],
            "trace_id": e["trace_id"],
        }
        pipe.publish(f"logs:{e['tenant_id']}", json.dumps(payload))
    await pipe.execute()


async def main() -> None:
    consumer = AIOKafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=settings.kafka_consumer_group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    dlq = AIOKafkaProducer(bootstrap_servers=settings.kafka_bootstrap)
    await consumer.start()
    await dlq.start()
    log.info("Consumer started on topic %s", settings.kafka_topic)

    queue: asyncio.Queue = asyncio.Queue(maxsize=settings.consumer_queue_max)
    high_watermark = int(settings.consumer_queue_max * 0.8)
    low_watermark = int(settings.consumer_queue_max * 0.2)
    stop = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    async def poller() -> None:
        paused = False
        while not stop.is_set():
            if not paused and queue.qsize() >= high_watermark:
                consumer.pause(*consumer.assignment())
                paused = True
                log.warning("Backpressure: paused partitions (queue=%s)", queue.qsize())
            elif paused and queue.qsize() <= low_watermark:
                consumer.resume(*consumer.assignment())
                paused = False
                log.info("Backpressure cleared: resumed partitions")
            batches = await consumer.getmany(timeout_ms=500, max_records=1000)
            for _tp, messages in batches.items():
                for msg in messages:
                    await queue.put(msg)  # blocks when full: natural backpressure

    async def batcher() -> None:
        timeout = settings.consumer_batch_timeout_ms / 1000.0
        while not stop.is_set() or not queue.empty():
            batch_msgs = []
            try:
                first = await asyncio.wait_for(queue.get(), timeout=0.5)
                batch_msgs.append(first)
            except asyncio.TimeoutError:
                continue
            deadline = loop.time() + timeout
            while len(batch_msgs) < settings.consumer_batch_size:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    break
                try:
                    batch_msgs.append(await asyncio.wait_for(queue.get(), timeout=remaining))
                except asyncio.TimeoutError:
                    break

            events: list[dict] = []
            for msg in batch_msgs:
                try:
                    events.append(parse_event(msg.value))
                except Exception as exc:  # noqa: BLE001 - poison message -> DLQ
                    log.warning("Sending unparseable message to DLQ: %s", exc)
                    await dlq.send_and_wait(settings.kafka_dlq_topic, value=msg.value)
            if events:
                await insert_batch(events)
                log.info("Inserted batch of %s events", len(events))
            await consumer.commit()

    poll_task = asyncio.create_task(poller())
    batch_task = asyncio.create_task(batcher())
    await stop.wait()
    log.info("Shutting down: draining queue")
    poll_task.cancel()
    await batch_task
    await consumer.stop()
    await dlq.stop()


if __name__ == "__main__":
    asyncio.run(main())
