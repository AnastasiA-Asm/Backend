import json
import logging
from uuid import uuid4

import asyncpg

from clients.kafka.settings import TOPIC
from observability.tracing import request_id, trace_id

logger = logging.getLogger(__name__)


class MissingTask(Exception):
    pass


class TaskPostgresStorage:
    @staticmethod
    async def create_moderation_task(
        connection: asyncpg.Connection,
        item_id: int,
    ) -> int | None:
        async with connection.transaction():
            # проверяем существование объявления
            item = await connection.fetchval(
                "SELECT id FROM advertisements WHERE id = $1 AND is_closed = FALSE FOR SHARE",
                item_id,
            )

            if item is None:
                return None

            # создаем задачу модерации
            task = await connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id)
                VALUES ($1)
                RETURNING id, created_at
                """,
                item_id,
            )

            event_id = uuid4()

            payload = {
                "event_id": str(event_id),
                "trace_id": trace_id.get() or request_id(),
                "task_id": task["id"],
                "item_id": item_id,
                "created_at": task["created_at"].isoformat(),
            }

            # сохраняем событие для отправки в Kafka
            await connection.execute(
                """
                INSERT INTO outbox (event_id, topic, key, payload)
                VALUES ($1, $2, $3, $4)
                """,
                event_id,
                TOPIC,
                str(item_id),
                json.dumps(payload),
            )

            return task["id"]

    @staticmethod
    async def read(connection, task_id):
        row = await connection.fetchrow(
            """
            SELECT id AS task_id, status, is_violation, error_message
            FROM moderation_results
            WHERE id = $1
            FOR SHARE
            """,
            task_id,
        )

        return row

    @staticmethod
    async def seen(connection, event_id):
        return await connection.fetchval(
            "SELECT 1 FROM processed_events WHERE event_id=$1", event_id
        )

    @staticmethod
    async def failure(connection, task_id):
        return await connection.fetchval(
            "SELECT error_message FROM moderation_results WHERE id=$1 AND status='failed'",
            task_id,
        )

    @staticmethod
    async def complete(connection, event_id, task_id, item_id, is_violation):
        # проверяем, обрабатывалось ли событие
        inserted = await connection.fetchval(
            """
            INSERT INTO processed_events (event_id)
            VALUES ($1)
            ON CONFLICT DO NOTHING
            RETURNING event_id
            """,
            event_id,
        )

        if inserted is None:
            return None

        # сохраняем результат модерации
        updated = await connection.fetchval(
            """
            UPDATE moderation_results
            SET status = 'completed',
                is_violation = $1,
                error_message = NULL,
                processed_at = NOW()
            WHERE id = $2 AND item_id = $3 AND status='pending'
            RETURNING EXTRACT(EPOCH FROM clock_timestamp() - created_at)
            """,
            is_violation,
            task_id,
            item_id,
        )

        if updated is None:
            raise MissingTask("Задача не найдена или не соответствует объявлению")
        return updated

    @staticmethod
    async def fail(connection, task_id, error):
        await connection.execute(
            """
            UPDATE moderation_results
            SET status = 'failed',
                is_violation = NULL,
                error_message = $1,
                processed_at = NOW()
            WHERE id = $2 AND status = 'pending'
            """,
            str(error),
            task_id,
        )
