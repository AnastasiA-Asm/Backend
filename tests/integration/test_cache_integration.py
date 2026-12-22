import asyncio
import json
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from redis import Redis
from redis.exceptions import RedisError

from clients.redis import redis_storage as storage
from workers import moderation_worker as worker

pytestmark = pytest.mark.integration


@pytest.fixture
def cache(cache_prefix):
    with Redis.from_url(storage.REDIS_URL, decode_responses=True) as client:
        try:
            yield client
        finally:
            keys = list(client.scan_iter(match=cache_prefix + "*"))
            if keys:
                client.delete(*keys)


@pytest.mark.parametrize("value", [True, False, None])
def test_storage(cache, value):
    async def check():
        async with storage.create_redis_client() as client:
            data = {"is_violation": value, "error_message": "Тест"}
            assert await storage.get_cached_result(client, 1) is None
            await storage.set_cached_result(client, 1, data)
            assert await storage.get_cached_result(client, 1) == data
            assert 0 < await client.ttl(storage.get_cache_key(1)) <= storage.CACHE_TTL
            await storage.set_cached_result(client, 2, data)
            await storage.set_cached_result(client, 1, {"status": "completed"})
            assert await storage.get_cached_result(client, 1) == {"status": "completed"}
            await storage.delete_cached_result(client, 1)
            await storage.delete_cached_result(client, 1)
            assert await storage.get_cached_result(client, 1) is None
            assert await storage.get_cached_result(client, 2) == data

    asyncio.run(check())


def test_expiration(cache, monkeypatch):
    monkeypatch.setattr(storage, "CACHE_TTL", 1)

    async def check():
        async with storage.create_redis_client() as client:
            await storage.set_cached_result(client, 1, {"task_id": 1})
            assert await storage.get_cached_result(client, 1) == {"task_id": 1}
            await asyncio.sleep(1.2)
            assert await storage.get_cached_result(client, 1) is None

    asyncio.run(check())


def test_pending_then_completed(client, db, task_id, cache, model_sleep):
    url = f"/moderation_result/{task_id}"
    key = storage.get_cache_key(task_id)
    assert client.get(url).json()["status"] == "pending"
    assert not cache.exists(key)
    db(
        "UPDATE moderation_results SET status='completed', is_violation=FALSE WHERE id=$1",
        task_id,
    )
    response = client.get(url)
    assert response.json()["is_violation"] is False
    assert json.loads(cache.get(key)) == response.json()
    assert client.get(url).json() == response.json()
    model_sleep.assert_not_awaited()


@pytest.mark.parametrize("failed", [True, False])
def test_worker_invalidates(cache, message, task_id, item_id, failed, db):
    key = storage.get_cache_key(task_id)
    cache.set(key, "old", ex=60)
    if failed:
        asyncio.run(worker.mark_task_failed(task_id, ValueError("Ошибка")))
    else:
        event = UUID(json.loads(message.value)["event_id"])
        asyncio.run(worker.process_event(event, task_id, item_id))
    assert not cache.exists(key)
    (row,) = db("SELECT status FROM moderation_results WHERE id=$1", task_id)
    assert row["status"] == ("failed" if failed else "completed")


def test_close_multiple(client, db, item_id, task_id, cache):
    (other,) = db(
        """INSERT INTO advertisements (user_id,name,description,category,images_qty)
                   SELECT user_id,name,description,category,images_qty FROM advertisements
                   WHERE id=$1 RETURNING id""",
        item_id,
    )
    (second,) = db(
        "INSERT INTO moderation_results(item_id) VALUES ($1) RETURNING id", item_id
    )
    (keep,) = db(
        "INSERT INTO moderation_results(item_id) VALUES ($1) RETURNING id", other["id"]
    )
    db("UPDATE moderation_results SET status='completed', is_violation=FALSE")
    for number in (task_id, second["id"], keep["id"]):
        assert client.get(f"/moderation_result/{number}").status_code == 200
        assert cache.exists(storage.get_cache_key(number))
    response = client.post("/close", params={"item_id": item_id})
    assert response.status_code == 200 and response.json() is True
    assert (
        db("SELECT is_closed FROM advertisements WHERE id=$1", item_id)[0]["is_closed"]
        is True
    )
    assert not db("SELECT id FROM moderation_results WHERE item_id=$1", item_id)
    for number in (task_id, second["id"]):
        assert not cache.exists(storage.get_cache_key(number))
        assert client.get(f"/moderation_result/{number}").status_code == 404
    assert cache.exists(storage.get_cache_key(keep["id"]))
    assert db("SELECT id FROM moderation_results WHERE id=$1", keep["id"])
    assert client.post("/async_predict", json={"item_id": item_id}).status_code == 404
    assert client.get("/simple_predict", params={"item_id": item_id}).status_code == 404


def test_close_twice_without_tasks(client, item_id):
    for _ in range(2):
        response = client.post("/close", params={"item_id": item_id})
        assert response.status_code == 200 and response.json() is True


def test_close_rollback(client, db, item_id, task_id, monkeypatch):
    delete = AsyncMock(side_effect=RedisError("offline"))
    monkeypatch.setattr(client.app.state.redis, "delete", delete)
    assert client.post("/close", params={"item_id": item_id}).status_code == 503
    delete.assert_awaited_once_with(
        storage.prediction_key(item_id), storage.get_cache_key(task_id)
    )
    assert (
        db("SELECT is_closed FROM advertisements WHERE id=$1", item_id)[0]["is_closed"]
        is False
    )
    assert db("SELECT id FROM moderation_results WHERE id=$1", task_id)


@pytest.mark.parametrize(
    "value, expected",
    [
        (None, 400),
        (0, 400),
        (-1, 400),
        ("abc", 400),
        (2147483648, 400),
        (2147483647, 404),
    ],
)
def test_close_invalid_or_missing(client, value, expected):
    params = {} if value is None else {"item_id": value}
    assert client.post("/close", params=params).status_code == expected


def test_close_pending(client, db, item_id, task_id):
    assert client.post("/close", params={"item_id": item_id}).status_code == 200
    assert not db("SELECT id FROM moderation_results WHERE id=$1", task_id)
    assert client.get(f"/moderation_result/{task_id}").status_code == 404


def test_close_during_cache_write(db, cache, item_id, task_id, monkeypatch):
    from clients.postgres import database
    from repositories import item_repository, task_repository

    db(
        "UPDATE moderation_results SET status='completed', is_violation=FALSE WHERE id=$1",
        task_id,
    )

    async def check():
        ready = asyncio.Event()
        resume = asyncio.Event()
        original = storage.set_cached_result

        async def pause_write(client, number, result):
            ready.set()
            await resume.wait()
            await original(client, number, result)

        monkeypatch.setattr(storage, "set_cached_result", pause_write)
        async with storage.create_redis_client() as client:
            async with database.connect_db() as conn:
                # приостанавливаем чтение между запросом к БД и записью в Redis
                read = asyncio.create_task(
                    task_repository.get_moderation_result(client, task_id)
                )
                await asyncio.wait_for(ready.wait(), timeout=5)
                close = asyncio.create_task(
                    item_repository.close_item(conn, client, item_id)
                )
                try:
                    await asyncio.wait([close], timeout=0.3)
                finally:
                    resume.set()
                await asyncio.wait_for(read, timeout=5)
                assert await asyncio.wait_for(close, timeout=5)
            assert await storage.get_cached_result(client, task_id) is None
            assert await task_repository.get_moderation_result(client, task_id) is None

    asyncio.run(check())
