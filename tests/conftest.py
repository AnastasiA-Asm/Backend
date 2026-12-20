from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

import item_repository
import moderation_service
import redis_storage


@pytest.fixture(autouse=True)
def model_sleep(monkeypatch):
    # убираем реальное ожидание модели во время тестов
    delay = AsyncMock()
    monkeypatch.setattr(moderation_service, "sleep", delay)
    return delay


@pytest.fixture(autouse=True)
def cache_prefix(monkeypatch):
    # у каждой проверки свои ключи, даже если номера задач совпадают
    prefix = f"test:{uuid4().hex}:"
    original = redis_storage.get_cache_key

    def test_key(task_id):
        return prefix + original(task_id)

    monkeypatch.setattr(redis_storage, "get_cache_key", test_key)
    monkeypatch.setattr(item_repository, "get_cache_key", test_key)
    import moderation_router
    original_prediction_key = moderation_router.prediction_key
    monkeypatch.setattr(moderation_router, "prediction_key", lambda ad: prefix + original_prediction_key(ad))
    return prefix
