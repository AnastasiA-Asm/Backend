import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from redis.exceptions import RedisError

from clients.redis import redis_storage
from models.schemas import PredictRequest
from repositories import task_repository as repo
from services import moderation_service


@pytest.fixture
def mocks(monkeypatch):
    cache = Mock()
    cache.read = AsyncMock(return_value=None)
    cache.write = AsyncMock()
    cache.connect = MagicMock()
    cache.fetch = AsyncMock()
    cache.connect.return_value.__aenter__.return_value = MagicMock()
    cache.connect.return_value.__aenter__.return_value.fetchrow = cache.fetch
    monkeypatch.setattr(repo, "connect_db", cache.connect)
    monkeypatch.setattr(redis_storage, "get_cached_result", cache.read)
    monkeypatch.setattr(redis_storage, "set_cached_result", cache.write)
    return cache


def result(status="completed", violation=False, error=None):
    return dict(task_id=17, status=status, is_violation=violation, error_message=error)


def test_cache_hit(mocks):
    client = Mock()
    mocks.read.return_value = result()
    assert asyncio.run(repo.get_moderation_result(client, 17)) == result()
    mocks.read.assert_awaited_once_with(client, 17)
    mocks.connect.assert_not_called()
    mocks.write.assert_not_awaited()


@pytest.mark.parametrize(
    "row",
    [
        result(),
        result(violation=True),
        result("failed", None, "Ошибка"),
        result("pending", None),
        None,
    ],
)
def test_cache_miss(mocks, row):
    client = Mock()
    mocks.fetch.return_value = row
    assert asyncio.run(repo.get_moderation_result(client, 17)) == row
    mocks.read.assert_awaited_once_with(client, 17)
    mocks.fetch.assert_awaited_once()
    assert mocks.fetch.await_args.args[1:] == (17,)
    if row and row["status"] != "pending":
        mocks.write.assert_awaited_once_with(client, 17, row)
    else:
        mocks.write.assert_not_awaited()


@pytest.mark.parametrize("failure", ["read", "write", "json"])
def test_cache_error(mocks, failure):
    if failure == "json":
        mocks.read.side_effect = json.JSONDecodeError("bad json", "{", 0)
    else:
        getattr(mocks, failure).side_effect = RedisError("offline")
    mocks.fetch.return_value = result()
    assert asyncio.run(repo.get_moderation_result(Mock(), 17)) == result()
    mocks.fetch.assert_awaited_once()
    mocks.write.assert_awaited_once()


@pytest.mark.parametrize("seconds", [0.1, 2.5, 6.0])
def test_model_delay(seconds, model_sleep, monkeypatch):
    uniform = Mock(return_value=seconds)
    monkeypatch.setattr(moderation_service.random, "uniform", uniform)
    ad = PredictRequest(
        seller_id=1,
        is_verified_seller=False,
        item_id=2,
        name="Phone",
        description="Test",
        category=1,
        images_qty=0,
    )
    assert asyncio.run(moderation_service.predict_with_delay(ad)) is True
    uniform.assert_called_once_with(0.1, 0.3)
    model_sleep.assert_awaited_once_with(seconds)


@pytest.mark.parametrize(
    "bad",
    [[], {}, {"task_id": 17}, dict(result(), task_id=18), result("pending", None)],
)
def test_bad_cache_payload(mocks, bad):
    from prometheus_client import REGISTRY

    labels = {"result": "error"}
    before = REGISTRY.get_sample_value("cache_requests_total", labels)
    mocks.read.return_value = bad
    mocks.fetch.return_value = result()
    assert asyncio.run(repo.get_moderation_result(Mock(), 17)) == result()
    assert REGISTRY.get_sample_value("cache_requests_total", labels) - before == 1
