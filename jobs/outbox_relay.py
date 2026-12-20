import json
from tracing import configure_logs, trace, kafka_headers
import metrics
from prometheus_client import start_http_server
import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer

from database import connect_db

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
    await asyncio.gather(monitor_outbox(), relay_loop())


async def relay_loop():
    while True:
        producer = AIOKafkaProducer(
            bootstrap_servers="localhost:9092",
        )

        try:
            await producer.start()
            logger.info("Relay запущен")

            while True:
                async with connect_db() as connection:
                    published = await publish_event(
                        connection,
                        producer,
                    )

                if not published:
                    await asyncio.sleep(1)

        except Exception as error:
            logger.exception("Ошибка Relay: %s", error)

        finally:
            await producer.stop()

        await asyncio.sleep(3)

if __name__ == "__main__":
    configure_logs("relay")

    try:
        start_http_server(8002)
        asyncio.run(run_relay())
    except KeyboardInterrupt:
        logger.info("Relay остановлен")