import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from clients.postgres import database
from main import app
from models.schemas import PredictRequest
from repositories import item_repository
from routes import moderation_router as router
from services import moderation_service as model


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0


def count(path, status):
    return sample("http_requests_total", method="GET", path=path, status=str(status))


@pytest.fixture
def client(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    with TestClient(app, raise_server_exceptions=False) as session:
        yield session


@pytest.fixture
def ad(monkeypatch):
    data = PredictRequest(
        seller_id=1,
        item_id=2,
        is_verified_seller=False,
        name="Phone",
        description="Test",
        category=1,
        images_qty=0,
    )
    db = MagicMock()
    db.return_value.__aenter__.return_value = MagicMock()
    db.return_value.__aenter__.return_value.fetchval = AsyncMock(return_value=2)
    monkeypatch.setattr(item_repository, "connect_db", db)
    monkeypatch.setattr(
        item_repository.items_repo, "get_prediction_data", AsyncMock(return_value=data)
    )
    monkeypatch.setattr(model, "MODEL_FAILURE_RATE", 0)
    return data


def test_routes(client, monkeypatch):
    path = "/moderation_result/{task_id}"
    monkeypatch.setattr(router, "get_moderation_result", AsyncMock(return_value=None))
    before = count(path, 404)
    for i in [1, 2]:
        assert client.get(f"/moderation_result/{i}").status_code == 404
    assert count(path, 404) - before == 2
    before = count("unmatched", 404)
    assert client.get("/unknown").status_code == 404
    assert count("unmatched", 404) - before == 1


def test_exception(client, monkeypatch):
    monkeypatch.setattr(
        router, "get_moderation_result", AsyncMock(side_effect=RuntimeError)
    )
    path = "/moderation_result/{task_id}"
    before = count(path, 500)
    active = sample("http_in_flight_requests")
    assert client.get("/moderation_result/1").status_code == 500
    assert count(path, 500) - before == 1
    assert sample("http_in_flight_requests") == active


@pytest.mark.parametrize("endpoint", ["/predict", "/simple_predict"])
def test_timeout(endpoint, client, ad, monkeypatch):
    monkeypatch.setattr(model, "sleep", asyncio.sleep)
    monkeypatch.setattr(model, "MODEL_DELAY_MIN_S", 0.05)
    monkeypatch.setattr(model, "MODEL_DELAY_MAX_S", 0.05)
    monkeypatch.setattr(model, "MODEL_TIMEOUT_S", 0.005)
    monkeypatch.setattr(app.state.redis, "get", AsyncMock(return_value=None))
    before = sample("model_predictions_total", result="timeout")
    if endpoint == "/predict":
        response = client.post(endpoint, json=ad.model_dump())
    else:
        response = client.get(endpoint, params={"item_id": 2})
    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert sample("model_predictions_total", result="timeout") - before == 1


@pytest.mark.parametrize("operation", ["get", "set"])
def test_no_redis(client, ad, monkeypatch, operation):
    for method in ["get", "set"]:
        mock = AsyncMock(
            return_value=None,
            side_effect=ConnectionError if method == operation else None,
        )
        monkeypatch.setattr(app.state.redis, method, mock)
    before = sample("cache_requests_total", result="error")
    assert client.get("/simple_predict?item_id=2").status_code == 200
    assert sample("cache_requests_total", result="error") - before == 1


@pytest.mark.parametrize(
    "pg,redis,status,code",
    [
        (True, True, "ok", 200),
        (False, True, "unavailable", 503),
        (True, False, "degraded", 200),
        (False, False, "unavailable", 503),
    ],
)
def test_health(client, monkeypatch, pg, redis, status, code):
    db = MagicMock()
    if not pg:
        db.return_value.__aenter__.side_effect = database.DatabaseUnavailable
    monkeypatch.setattr(database, "connect_db", db)
    ping = AsyncMock(side_effect=None if redis else ConnectionError)
    monkeypatch.setattr(app.state.redis, "ping", ping)
    before = count("/health/ready", code)
    assert client.get("/health/live").status_code == 200
    db.assert_not_called()
    ping.assert_not_called()
    response = client.get("/health/ready")
    assert response.status_code == code
    assert response.json()["status"] == status
    assert count("/health/ready", code) == before


def test_pool_timeout(client, monkeypatch):
    monkeypatch.setattr(app.state.redis, "get", AsyncMock(return_value=None))
    pool = MagicMock()
    pool.acquire = AsyncMock(side_effect=TimeoutError)
    context = MagicMock()
    context.get.return_value = pool
    monkeypatch.setattr(database, "pool", context)
    assert client.get("/simple_predict?item_id=1").status_code == 503
    pool.acquire.assert_awaited_once_with(timeout=0.5)


def test_injected_error(client, ad, monkeypatch):
    monkeypatch.setattr(model, "MODEL_FAILURE_RATE", 1)
    before = sample("model_predictions_total", result="error")
    assert client.post("/predict", json=ad.model_dump()).status_code == 500
    assert sample("model_predictions_total", result="error") - before == 1


def test_cache_hit(client, ad, monkeypatch, model_sleep):
    monkeypatch.setattr(app.state.redis, "get", AsyncMock(return_value="0"))
    before = sample("cache_requests_total", result="hit")
    assert client.get("/simple_predict?item_id=2").json() is False
    model_sleep.assert_not_awaited()
    assert sample("cache_requests_total", result="hit") - before == 1


def test_excluded_routes(client):
    for path in ("/metrics", "/health/live"):
        before = count(path, 200)
        response = client.get(path)
        assert response.status_code == 200
        assert count(path, 200) == before
    assert "http_in_flight_requests" in client.get("/metrics").text


def test_cache_corrupt(client, ad, monkeypatch):
    monkeypatch.setattr(app.state.redis, "get", AsyncMock(return_value="invalid"))
    write = AsyncMock()
    monkeypatch.setattr(app.state.redis, "set", write)
    before = sample("cache_requests_total", result="error")
    assert client.get("/simple_predict?item_id=2").json() is True
    assert sample("cache_requests_total", result="error") - before == 1
    write.assert_awaited_once()


@pytest.mark.parametrize("reason", [TimeoutError, OSError])
def test_readiness_query_failure(client, monkeypatch, reason):
    db = MagicMock()
    db.return_value.__aenter__.return_value.fetchval = AsyncMock(side_effect=reason)
    monkeypatch.setattr(database, "connect_db", db)
    response = client.get("/health/ready")
    assert response.status_code == 503
    assert response.json()["dependency"] == "postgres"


def test_invalid_message_dlq():
    from types import SimpleNamespace

    from workers import moderation_worker as worker

    message = SimpleNamespace(
        value=b"broken", key=None, topic="test", partition=0, offset=0
    )
    producer = AsyncMock()
    before = sample("moderation_dlq_total")
    failed = sample("moderation_messages_total", status="failed")
    asyncio.run(worker.handle_message(message, producer))
    assert sample("moderation_dlq_total") - before == 1
    assert sample("moderation_messages_total", status="failed") - failed == 1
    producer.send_and_wait.side_effect = RuntimeError
    with pytest.raises(RuntimeError):
        asyncio.run(worker.handle_message(message, producer))
    assert sample("moderation_dlq_total") - before == 1
