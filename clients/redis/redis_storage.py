import json
import os

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")

# 10 минут достаточно для повторных запросов результата.
# TTL ограничивает время хранения редко используемых записей.
# При изменении данных кэш удаляется отдельно.
CACHE_TTL = 600


def create_redis_client() -> Redis:
    return Redis.from_url(
        REDIS_URL,
        decode_responses=True,
        retry=Retry(NoBackoff(), 0),
        socket_connect_timeout=0.15,
        socket_timeout=0.15,
    )


def get_cache_key(task_id: int) -> str:
    return f"moderation_result:{task_id}"


async def get_cached_result(
    client: Redis,
    task_id: int,
) -> dict | None:
    key = get_cache_key(task_id)
    value = await client.get(key)

    if value is None:
        return None

    return json.loads(value)


async def set_cached_result(
    client: Redis,
    task_id: int,
    result: dict,
) -> None:
    key = get_cache_key(task_id)

    await client.set(
        key,
        json.dumps(result, ensure_ascii=False),
        ex=CACHE_TTL,
    )


async def delete_cached_result(
    client: Redis,
    task_id: int,
) -> None:
    key = get_cache_key(task_id)
    await client.delete(key)


def prediction_key(item_id):
    return f"prediction:{item_id}"


class RedisStorage:
    def __init__(self, client):
        self.client = client

    async def read(self, task_id):
        return await get_cached_result(self.client, task_id)

    async def write(self, task_id, result):
        await set_cached_result(self.client, task_id, result)

    async def delete(self, task_id):
        await delete_cached_result(self.client, task_id)

    async def delete_item(self, item_id, task_ids):
        await self.client.delete(
            prediction_key(item_id), *(get_cache_key(t) for t in task_ids)
        )

    async def read_prediction(self, item_id):
        value = await self.client.get(prediction_key(item_id))
        if value not in (None, "0", "1"):
            raise ValueError("Некорректное значение в кэше")
        return None if value is None else value == "1"

    async def write_prediction(self, item_id, result):
        await self.client.set(prediction_key(item_id), str(int(result)), ex=CACHE_TTL)
