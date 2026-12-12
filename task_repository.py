import json
from uuid import uuid4

import asyncpg

async def create_moderation_task(
    connection: asyncpg.Connection,
    item_id: int,
) -> int | None:
    async with connection.transaction():
        # проверяем существование объявления
        item = await connection.fetchval(
            "SELECT id FROM items WHERE id = $1 FOR KEY SHARE",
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
            "moderation.requests",
            str(item_id),
            json.dumps(payload),
        )

        return task["id"]
    
async def get_moderation_result(
    connection: asyncpg.Connection,
    task_id: int,
) -> asyncpg.Record | None:
    return await connection.fetchrow(
        """
        SELECT
            id AS task_id,
            status,
            is_violation,
            error_message
        FROM moderation_results
        WHERE id = $1
        """,
        task_id,
    )