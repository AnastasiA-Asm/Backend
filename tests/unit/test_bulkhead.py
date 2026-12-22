import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from main import app
from observability.tracing import JsonFormatter, from_message, trace, trace_id
from repositories import item_repository
from services import bulkhead, moderation_service

AD = dict(
    seller_id=1,
    item_id=2,
    is_verified_seller=False,
    name="Phone",
    description="Test",
    category=1,
    images_qty=0,
)


@pytest.fixture
def client(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(bulkhead, "MODEL_MAX_CONCURRENCY", 1)
    monkeypatch.setattr(bulkhead, "MODEL_QUEUE_TIMEOUT_S", 0.01)
    with TestClient(app) as session:
        yield session


@pytest.mark.parametrize("endpoint", ["/predict", "/simple_predict"])
def test_full_queue(client, endpoint, monkeypatch, model_sleep):
    db = MagicMock()
    db.return_value.__aenter__.return_value.fetchval = AsyncMock(return_value=2)
    monkeypatch.setattr(item_repository, "connect_db", db)
    monkeypatch.setattr(
        item_repository.items_repo,
        "get_prediction_data",
        AsyncMock(return_value=SimpleNamespace(**AD)),
    )
    monkeypatch.setattr(app.state.redis, "get", AsyncMock(return_value=None))
    before = REGISTRY.get_sample_value("model_rejected_total")
    active = REGISTRY.get_sample_value("model_in_flight")
    slots = app.state.slots
    client.portal.call(slots.semaphore.acquire)
    try:
        if endpoint == "/predict":
            r = client.post(endpoint, json=AD)
        else:
            r = client.get(endpoint, params={"item_id": 2})
        assert r.status_code == 503
        assert int(r.headers["Retry-After"]) >= 1
        assert r.headers["X-Request-ID"]
        assert REGISTRY.get_sample_value("model_rejected_total") - before == 1
        assert REGISTRY.get_sample_value("model_in_flight") == active
        model_sleep.assert_not_awaited()
    finally:
        client.portal.call(slots.semaphore.release)
    assert client.post("/predict", json=AD).status_code == 200


@pytest.mark.parametrize("exc,code", [(TimeoutError, 503), (RuntimeError, 500)])
def test_release_on_failure(client, monkeypatch, exc, code):
    before = REGISTRY.get_sample_value("model_in_flight")

    async def fail(ad):
        assert REGISTRY.get_sample_value("model_in_flight") == before + 1
        raise exc

    with monkeypatch.context() as patch:
        patch.setattr(moderation_service, "predict_with_delay", fail)
        response = client.post("/predict", json=AD)
        assert response.status_code == code
        assert "Retry-After" not in response.headers
    assert REGISTRY.get_sample_value("model_in_flight") == before
    assert client.post("/predict", json=AD).status_code == 200


def test_cancellation_and_zero_wait():
    async def run():
        gate = bulkhead.ModelSlots(1, 0)
        started = asyncio.Event()

        async def hold():
            async with gate.slot():
                started.set()
                await asyncio.Event().wait()

        task = asyncio.create_task(hold())
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        async with gate.slot():
            assert gate.semaphore.locked()
        unlimited = bulkhead.ModelSlots(0, 0)
        async with unlimited.slot(), unlimited.slot():
            assert unlimited.semaphore is None

    before = REGISTRY.get_sample_value("model_in_flight")
    asyncio.run(run())
    assert REGISTRY.get_sample_value("model_in_flight") == before


def test_id_and_metrics(client):
    key = "test-42-trace"
    r = client.get("/unknown", headers={"X-Request-ID": key})
    assert r.headers["X-Request-ID"] == key
    first = client.get("/").headers["X-Request-ID"]
    second = client.get("/").headers["X-Request-ID"]
    assert first and first != second and first != key
    metrics = client.get("/metrics").text
    assert key not in metrics and "trace_id=" not in metrics


def test_trace_isolation():
    async def job(key):
        with trace(key):
            await asyncio.sleep(0)
            record = logging.LogRecord("test", 20, "", 1, "one\ntwo", (), None)
            line = JsonFormatter("api").format(record)
            assert len(line.splitlines()) == 1
            return json.loads(line)["trace_id"]

    async def run():
        return await asyncio.gather(job("a"), job("b"))

    assert asyncio.run(run()) == ["a", "b"]
    assert trace_id.get() is None


def test_header_priority():
    message = SimpleNamespace(
        headers=[("trace_id", b"from-header")], value=b'{"trace_id":"payload"}'
    )
    assert from_message(message) == "from-header"
    message.headers = []
    assert from_message(message) == "payload"


def test_cache_skips_full_queue(client, monkeypatch):
    db = MagicMock()
    db.return_value.__aenter__.return_value.fetchval = AsyncMock(return_value=2)
    monkeypatch.setattr(item_repository, "connect_db", db)
    monkeypatch.setattr(
        item_repository.items_repo,
        "get_prediction_data",
        AsyncMock(return_value=SimpleNamespace(**AD)),
    )
    monkeypatch.setattr(app.state.redis, "get", AsyncMock(return_value="1"))
    slots = app.state.slots
    client.portal.call(slots.semaphore.acquire)
    try:
        assert client.get("/simple_predict?item_id=2").json() is True
    finally:
        client.portal.call(slots.semaphore.release)


def test_trace_on_dlq():
    from workers import moderation_worker as worker

    producer = AsyncMock()
    message = SimpleNamespace(
        headers=[("trace_id", b"dead")],
        value=b"broken",
        topic="test",
        partition=0,
        offset=0,
        key=None,
    )
    asyncio.run(worker.handle_message(message, producer))
    assert producer.send_and_wait.await_args.kwargs["headers"] == [
        ("trace_id", b"dead")
    ]
    assert trace_id.get() is None


def test_waiter_gets_slot():
    async def run():
        slots = bulkhead.ModelSlots(1, 1)

        async def waiter():
            async with slots.slot():
                return True

        async with slots.slot():
            waiting = asyncio.create_task(waiter())
            await asyncio.sleep(0)
            assert not waiting.done()
        assert await waiting

    asyncio.run(run())
