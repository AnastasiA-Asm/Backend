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

        # отправляем сообщение в Kafka
        await producer.send_and_wait(
            event["topic"],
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

async def run_relay():
    while True:
        producer = AIOKafkaProducer(
            bootstrap_servers="localhost:9092",
        )

        try:
            await producer.start()
            logger.info("Relay запущен")

            async with connect_db() as connection:
                while True:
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
    logging.basicConfig(level=logging.INFO)

    try:
        asyncio.run(run_relay())
    except KeyboardInterrupt:
        logger.info("Relay остановлен")