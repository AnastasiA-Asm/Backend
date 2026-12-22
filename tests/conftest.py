from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from clients.redis import redis_storage
from observability import audit_log
from services import moderation_service


@pytest.fixture(autouse=True)
def audit_path(tmp_path, monkeypatch):
    # тесты не пишут в рабочий журнал проекта
    path = tmp_path / "audit" / "predictions.jsonl"
    monkeypatch.setattr(audit_log, "AUDIT_LOG", path)
    return path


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
    original_prediction_key = redis_storage.prediction_key
    monkeypatch.setattr(
        redis_storage,
        "prediction_key",
        lambda number: prefix + original_prediction_key(number),
    )
    return prefix
