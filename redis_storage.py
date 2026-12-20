from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
import json
import os

from redis.asyncio import Redis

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
        socket_connect_timeout=.15,
        socket_timeout=.15,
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