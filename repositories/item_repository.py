import logging

from redis.exceptions import RedisError

from clients.postgres.database import connect_db
from clients.postgres.item_storage import ItemPostgresStorage
from clients.redis.redis_storage import RedisStorage
from observability import metrics

logger = logging.getLogger(__name__)


class ItemRepository:
    def __init__(self, storage=ItemPostgresStorage, cache=RedisStorage):
        self.storage = storage
        self.cache = cache

    async def create_item(self, connection, **fields):
        return await self.storage.create_item(connection, **fields)

    async def get_prediction_data(self, connection, item_id):
        return await self.storage.get_prediction_data(connection, item_id)

    async def close_item(self, connection, client, item_id):
        async with connection.transaction():
            tasks = await self.storage.close(connection, item_id)
            if tasks is None:
                return False
            await self.cache(client).delete_item(item_id, tasks)
            return True

    async def prediction(self, client, item_id, infer):
        cache = self.cache(client)
        try:
            result = await cache.read_prediction(item_id)
            metrics.cache.labels("miss" if result is None else "hit").inc()
            if result is not None:
                return result
        except (RedisError, OSError, ValueError):
            metrics.cache.labels("error").inc()
            logger.warning("Ошибка чтения Redis", exc_info=True)
        async with connect_db() as conn:
            ad = await self.get_prediction_data(conn, item_id)
        if ad is None:
            return None
        result = await infer(ad)
        # Не держим соединение во время инференса. Проверяем закрытие перед записью.
        async with connect_db() as conn:
            async with conn.transaction():
                if await self.storage.lock_open(conn, item_id) is None:
                    return None
                try:
                    await cache.write_prediction(item_id, result)
                except (RedisError, OSError):
                    metrics.cache.labels("error").inc()
                    logger.warning("Ошибка записи Redis", exc_info=True)
        return result


items_repo = ItemRepository()
create_item = items_repo.create_item
get_prediction_data = items_repo.get_prediction_data
close_item = items_repo.close_item
