from __future__ import annotations

import asyncio
import json
import logging
import signal

import asyncpg
from aiokafka import AIOKafkaProducer
from prometheus_client import start_http_server

from clients.kafka.client import producer as create_producer
from clients.kafka.settings import RELAY_PORT
from clients.postgres.database import connect_db
from observability import metrics
from observability.tracing import configure_logs, kafka_headers, trace

logger = logging.getLogger(__name__)


async def publish_event(
    connection: asyncpg.Connection,
    producer: AIOKafkaProducer,
) -> bool:
    async with connection.transaction():
        # получаем неотправленное событие
        event = await connection.fetchrow(
            """
            SELECT event_id, topic, key, payload
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
            """
        )

        if event is None:
            return False

        payload = json.loads(event["payload"])
        with trace(payload.get("trace_id") or str(event["event_id"])):
            # отправляем сообщение в Kafka
            await producer.send_and_wait(
                event["topic"],
                headers=kafka_headers(),
                key=event["key"].encode("utf-8"),
                value=event["payload"].encode("utf-8"),
            )

            # отмечаем событие как отправленное
            await connection.execute(
                """
                UPDATE outbox
                SET published_at = NOW()
                WHERE event_id = $1
                """,
                event["event_id"],
            )

            logger.info("Событие %s отправлено", event["event_id"])
    metrics.relay_published.inc()
    return True


async def monitor_outbox():
    while True:
        try:
            async with connect_db() as connection:
                row = await connection.fetchrow("""
                    SELECT count(*) AS n,
                           COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0) AS age
                    FROM outbox WHERE published_at IS NULL
                """)
            metrics.pending.set(row["n"])
            metrics.oldest.set(float(row["age"]))
        except Exception:
            logger.exception("Ошибка чтения outbox")
        await asyncio.sleep(2)


async def run_relay():
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def request_shutdown(signum, frame):
        loop.call_soon_threadsafe(stop_event.set)

    signal.signal(signal.SIGINT, request_shutdown)
    signal.signal(signal.SIGTERM, request_shutdown)

    monitor = asyncio.create_task(monitor_outbox())
    try:
        # текущее событие отправляется до конца, новое после сигнала не берём
        await relay_loop(stop_event)
    finally:
        monitor.cancel()
        await asyncio.gather(monitor, return_exceptions=True)
    logger.info("Relay остановлен")


async def relay_loop(stop_event=None):
    def running():
        return stop_event is None or not stop_event.is_set()

    while running():
        producer = create_producer()

        try:
            await producer.start()
            logger.info("Relay запущен")

            while running():
                async with connect_db() as connection:
                    published = await publish_event(
                        connection,
                        producer,
                    )

                if not published:
                    await asyncio.sleep(1)

        except Exception as error:
            metrics.relay_errors.inc()
            logger.exception("Ошибка Relay: %s", error)

        finally:
            await producer.stop()

        if running():
            await asyncio.sleep(3)


if __name__ == "__main__":
    configure_logs("relay")
    start_http_server(RELAY_PORT)
    asyncio.run(run_relay())
