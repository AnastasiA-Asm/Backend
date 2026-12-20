from tracing import trace_id, request_id
import metrics
import logging
import json
from uuid import uuid4

import asyncpg
from redis.asyncio import Redis
from redis.exceptions import RedisError

from database import connect_db
from redis_storage import get_cached_result, set_cached_result


logger = logging.getLogger(__name__)


async def create_moderation_task(
    connection: asyncpg.Connection,
    item_id: int,
) -> int | None:
    async with connection.transaction():
        # проверяем существование объявления
        item = await connection.fetchval(
            "SELECT id FROM items WHERE id = $1 AND is_closed = FALSE FOR SHARE",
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
            "moderation.requests",
            str(item_id),
            json.dumps(payload),
        )

        return task["id"]
    

async def get_moderation_result(
    client: Redis,
    task_id: int,
) -> dict | None:
    try:
        cached_result = await get_cached_result(client, task_id)
        if cached_result is not None:
            from schemas import ModerationResultResponse
            cached = ModerationResultResponse.model_validate(cached_result)
            if cached.task_id != task_id or cached.status not in ("completed", "failed"):
                raise ValueError("Некорректный результат в Redis")
        metrics.cache.labels("miss" if cached_result is None else "hit").inc()
        if cached_result is not None:
            return cached_result
    except (RedisError, OSError, ValueError):
        metrics.cache.labels("error").inc()
        logger.warning("Не удалось прочитать результат из Redis", exc_info=True)

    async with connect_db() as connection:
        async with connection.transaction():
            # Удерживаем блокировку до записи в кэш, чтобы /close
            # не удалил результат между чтением из БД и записью в Redis.
            row = await connection.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results
                WHERE id = $1
                FOR SHARE
                """,
                task_id,
            )

            if row is None:
                return None

            result = dict(row)
            if result["status"] in ("completed", "failed"):
                try:
                    await set_cached_result(client, task_id, result)
                except (RedisError, OSError):
                    metrics.cache.labels("error").inc()
                    logger.warning("Не удалось сохранить результат в Redis", exc_info=True)

            return result
