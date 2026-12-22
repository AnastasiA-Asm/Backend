import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from clients.postgres import database
from clients.redis import redis_storage
from jobs.moderation_monitor import get_metrics
from repositories.item_repository import items_repo
from scripts.migrate import MIGRATIONS, migrate
from workers.outbox_relay import publish_event

pytestmark = pytest.mark.integration


def test_slow_query_returns_503(monkeypatch, db, task_id):
    from fastapi.testclient import TestClient

    from main import app

    monkeypatch.setattr(database, "COMMAND_TIMEOUT_S", 0.2)

    async def hold(ready, release):
        async with database.connect_db() as conn:
            async with conn.transaction():
                await conn.execute(
                    "SELECT 1 FROM moderation_results WHERE id=$1 FOR UPDATE", task_id
                )
                ready.set()
                await asyncio.to_thread(release.wait, 5)

    import threading

    ready, release = threading.Event(), threading.Event()
    holder = threading.Thread(target=lambda: asyncio.run(hold(ready, release)))
    holder.start()
    try:
        assert ready.wait(5)
        with TestClient(app) as client:
            url = f"/moderation_result/{task_id}"
            assert client.get(url).status_code == 503
            release.set()
            holder.join()
            # то же приложение отвечает сразу после снятия блокировки
            assert client.get(url).status_code == 200
    finally:
        release.set()
        holder.join()


def test_close_during_inference(db, item_id):
    async def run():
        async with redis_storage.create_redis_client() as redis:

            async def infer(ad):
                async with database.connect_db() as conn:
                    assert await items_repo.close_item(conn, redis, item_id)
                return True

            assert await items_repo.prediction(redis, item_id, infer) is None
            assert await redis.get(redis_storage.prediction_key(item_id)) is None

    asyncio.run(run())


def test_two_relays_send_event_once(db, task_id):
    async def run():
        entered, release = asyncio.Event(), asyncio.Event()

        async def send(*args, **kwargs):
            entered.set()
            await release.wait()

        first, second = AsyncMock(), AsyncMock()
        first.send_and_wait.side_effect = send
        async with database.connect_db() as one, database.connect_db() as two:
            task = asyncio.create_task(publish_event(one, first))
            await asyncio.wait_for(entered.wait(), 5)
            assert await publish_event(two, second) is False
            release.set()
            assert await task is True
        second.send_and_wait.assert_not_awaited()

    asyncio.run(run())


def test_monitor_metrics(db, task_id, item_id):
    db(
        "INSERT INTO moderation_results(item_id,status,processed_at) VALUES ($1,'failed',now()), ($1,'failed',now()-interval '2 hours')",
        item_id,
    )
    data = asyncio.run(get_metrics())
    assert data["pending_count"] == data["outbox_count"] == 1
    assert data["failed_last_hour"] == 1
    assert data["alert"] is False
    db(
        "UPDATE moderation_results SET created_at=now()-interval '11 minutes' WHERE id=$1",
        task_id,
    )
    data = asyncio.run(get_metrics())
    assert data["oldest_pending_seconds"] >= 660
    assert data["alert"] is True


@pytest.mark.parametrize("partial", [False, True])
def test_migrate_previous_schema(partial):
    async def run():
        name = "test_" + uuid4().hex
        async with database.connect_db() as conn:
            tx = conn.transaction()
            await tx.start()
            try:
                await conn.execute(f"CREATE SCHEMA {name}")
                await conn.execute(f"SET LOCAL search_path TO {name}")
                if partial:
                    await conn.execute("CREATE TABLE users(id int)")
                    with pytest.raises(RuntimeError, match="V0001"):
                        await migrate(conn)
                    return
                # база в состоянии третьей домашней работы, с данными
                (sql,) = MIGRATIONS.glob("V0001__*.sql")
                await conn.execute(sql.read_text(encoding="utf-8-sig"))
                await conn.execute("""
                    INSERT INTO users(first_name,last_name,is_verified,violations_qty)
                    VALUES ('A','B',false,0);
                    INSERT INTO items(user_id,name,description,category,images_qty)
                    SELECT id,'Phone','Test',1,0 FROM users;
                """)
                await migrate(conn)
                row = await conn.fetchrow("SELECT name, is_closed FROM advertisements")
                assert dict(row) == {"name": "Phone", "is_closed": False}
            finally:
                await tx.rollback()

    asyncio.run(run())
