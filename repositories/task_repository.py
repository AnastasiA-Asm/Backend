import logging

from redis.asyncio import Redis
from redis.exceptions import RedisError

from clients.postgres.database import connect_db
from clients.postgres.task_storage import TaskPostgresStorage
from clients.redis.redis_storage import RedisStorage, create_redis_client
from observability import metrics

logger = logging.getLogger(__name__)


class TaskRepository:
    def __init__(self, storage=TaskPostgresStorage, cache=RedisStorage):
        self.storage = storage
        self.cache = cache

    async def seen(self, connection, event_id):
        return await self.storage.seen(connection, event_id)

    async def failure(self, connection, task_id):
        return await self.storage.failure(connection, task_id)

    async def create_moderation_task(self, connection, item_id):
        return await self.storage.create_moderation_task(connection, item_id)

    async def invalidate(self, task_id):
        try:
            async with create_redis_client() as client:
                await self.cache(client).delete(task_id)
        except (RedisError, OSError):
            metrics.cache.labels("error").inc()
            logger.warning("Не удалось удалить кэш задачи %s", task_id, exc_info=True)

    async def complete(self, event_id, task_id, item_id, is_violation):
        async with connect_db() as conn:
            async with conn.transaction():
                elapsed = await self.storage.complete(
                    conn, event_id, task_id, item_id, is_violation
                )
        if elapsed is not None:
            await self.invalidate(task_id)
        return elapsed

    async def fail(self, task_id, error):
        async with connect_db() as conn:
            await self.storage.fail(conn, task_id, error)
        await self.invalidate(task_id)

    async def get_moderation_result(
        self,
        client: Redis,
        task_id: int,
    ) -> dict | None:
        try:
            cached_result = await self.cache(client).read(task_id)
            if cached_result is not None:
                from models.schemas import ModerationResultResponse

                cached = ModerationResultResponse.model_validate(cached_result)
                if cached.task_id != task_id or cached.status not in (
                    "completed",
                    "failed",
                ):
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
                row = await self.storage.read(connection, task_id)
                if row is None:
                    return None

                result = dict(row)
                if result["status"] in ("completed", "failed"):
                    try:
                        await self.cache(client).write(task_id, result)
                    except (RedisError, OSError):
                        metrics.cache.labels("error").inc()
                        logger.warning(
                            "Не удалось сохранить результат в Redis", exc_info=True
                        )

                return result


tasks = TaskRepository()
create_moderation_task = tasks.create_moderation_task
get_moderation_result = tasks.get_moderation_result
