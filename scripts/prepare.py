"""Инициализация стенда при запуске всех процессов в Compose."""

import asyncio
import json
from pathlib import Path

from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from clients.kafka.settings import DLQ_TOPIC, KAFKA_SERVER, TOPIC
from clients.postgres.database import connect_db
from scripts.migrate import migrate
from scripts.seed import seed


async def main():
    admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA_SERVER)
    await admin.start()
    try:
        existing = await admin.list_topics()
        missing = [
            NewTopic(name, count, 1)
            for name, count in [(TOPIC, 3), (DLQ_TOPIC, 1)]
            if name not in existing
        ]
        if missing:
            await admin.create_topics(missing)
        if not {TOPIC, DLQ_TOPIC}.issubset(await admin.list_topics()):
            raise RuntimeError("Не удалось создать топики Kafka")
    finally:
        await admin.close()
    async with connect_db() as conn:
        await migrate(conn)
        ids_path = Path("load/ids.json")
        ids = json.loads(ids_path.read_text()) if ids_path.exists() else []
        if ids and await conn.fetchval(
            "SELECT count(*) FROM advertisements WHERE id=ANY($1::int[]) AND NOT is_closed",
            ids,
        ) == len(ids):
            return
    await seed()


if __name__ == "__main__":
    asyncio.run(main())
