import asyncio
from uuid import uuid4

import pytest

from clients.postgres import database
from scripts.migrate import migrate

pytestmark = pytest.mark.integration


def test_migration_twice():
    async def run():
        name = "test_" + uuid4().hex
        async with database.connect_db() as conn:
            tx = conn.transaction()
            await tx.start()
            try:
                await conn.execute(f"CREATE SCHEMA {name}")
                await conn.execute(f"SET LOCAL search_path TO {name}")
                await migrate(conn)
                await conn.execute(
                    "INSERT INTO users(first_name,last_name,is_verified,violations_qty) VALUES ('A','B',false,0)"
                )
                await migrate(conn)
                assert await conn.fetchval("SELECT count(*) FROM users") == 1
                assert (
                    await conn.fetchval("SELECT count(is_closed) FROM advertisements")
                    == 0
                )
            finally:
                await tx.rollback()

    asyncio.run(run())


def test_cache_after_close(client, item_id, model_sleep, cache_prefix):
    url = f"/simple_predict?item_id={item_id}"
    key = cache_prefix + f"prediction:{item_id}"
    from redis import Redis

    from clients.redis.redis_storage import REDIS_URL

    with Redis.from_url(REDIS_URL) as cache:
        cache.delete(key)
        try:
            assert client.get(url).json() is True
            assert client.get(url).json() is True
            model_sleep.assert_awaited_once()
            assert client.post(f"/close?item_id={item_id}").status_code == 200
            assert not cache.exists(key)
            assert client.get(url).status_code == 404
        finally:
            cache.delete(key)


def test_outbox_metrics(db, task_id, monkeypatch):
    from unittest.mock import AsyncMock

    from prometheus_client import REGISTRY

    from workers import outbox_relay

    async def once():
        with monkeypatch.context() as patch:
            patch.setattr(
                outbox_relay.asyncio,
                "sleep",
                AsyncMock(side_effect=asyncio.CancelledError),
            )
            with pytest.raises(asyncio.CancelledError):
                await outbox_relay.monitor_outbox()

    db("UPDATE outbox SET created_at=now()-interval '10 seconds'")
    asyncio.run(once())
    assert REGISTRY.get_sample_value("outbox_unpublished") == 1
    assert REGISTRY.get_sample_value("outbox_oldest_unpublished_age_seconds") >= 10
    db("UPDATE outbox SET published_at=now()")
    asyncio.run(once())
    assert REGISTRY.get_sample_value("outbox_unpublished") == 0
    assert REGISTRY.get_sample_value("outbox_oldest_unpublished_age_seconds") == 0
