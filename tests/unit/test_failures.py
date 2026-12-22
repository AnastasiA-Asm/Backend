"""Сбои, при которых сервис должен ответить или продолжить работу."""

import asyncio
import json
import signal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call
from uuid import uuid4

import asyncpg
import pytest
from fastapi.testclient import TestClient
from filelock import FileLock
from prometheus_client import REGISTRY
from redis.exceptions import RedisError

from clients.kafka import client as kafka
from clients.postgres import database
from jobs import moderation_monitor as monitor
from main import app
from repositories import task_repository
from routes import moderation_router as router
from workers import moderation_worker as worker
from workers import outbox_relay as relay


def message(value=None):
    data = dict(
        event_id=str(uuid4()), task_id=42, item_id=3, created_at="2026-12-01T10:00:00"
    )
    return SimpleNamespace(
        value=json.dumps(data).encode() if value is None else value,
        key=b"3",
        topic=worker.TOPIC,
        partition=1,
        offset=88,
    )


@pytest.mark.parametrize(
    "error",
    [
        database.DatabaseUnavailable("offline"),
        asyncpg.ConnectionDoesNotExistError("closed"),
        asyncpg.AdminShutdownError("restart"),
        asyncpg.InterfaceError("closed"),
        TimeoutError(),
    ],
)
def test_database_failure_returns_503(monkeypatch, error):
    monkeypatch.setattr(router, "get_moderation_result", AsyncMock(side_effect=error))
    with TestClient(app) as client:
        response = client.get("/moderation_result/1")
    assert response.status_code == 503
    assert response.json() == {"detail": "PostgreSQL недоступен"}
    assert response.headers["X-Request-ID"]


def test_pool_has_time_limits(monkeypatch):
    create = MagicMock()
    monkeypatch.setattr(database.asyncpg, "create_pool", create)
    database.create_pool()
    assert create.call_args.kwargs["command_timeout"] == database.COMMAND_TIMEOUT_S


def test_unexpected_error_goes_to_dlq(monkeypatch):
    process = AsyncMock(side_effect=RuntimeError("bug"))
    failed, producer = AsyncMock(), AsyncMock()
    monkeypatch.setattr(worker, "process_event", process)
    monkeypatch.setattr(worker, "mark_task_failed", failed)
    monkeypatch.setattr(worker, "backoff_delay", lambda _: 0)
    asyncio.run(worker.handle_message(message(), producer))
    assert process.await_count == worker.MAX_ATTEMPTS
    failed.assert_awaited_once()
    payload = json.loads(producer.send_and_wait.await_args.kwargs["value"])
    assert payload["error_type"] == "RuntimeError"
    assert payload["attempts"] == worker.MAX_ATTEMPTS


def test_dlq_failure_keeps_offset(monkeypatch):
    msg = message(b"broken")
    tp = worker.TopicPartition(msg.topic, msg.partition)
    consumer = MagicMock()
    consumer.assignment.return_value = {tp}
    consumer.getmany = AsyncMock(return_value={tp: [msg]})
    producer = AsyncMock()
    producer.send_and_wait.side_effect = [RuntimeError("dlq"), None]
    monkeypatch.setattr(worker, "backoff_delay", lambda _: 0)

    async def run():
        stop = asyncio.Event()
        consumer.commit = AsyncMock(side_effect=lambda _: stop.set())
        await asyncio.wait_for(worker.consume_messages(consumer, producer, stop), 2)

    asyncio.run(run())
    consumer.seek.assert_called_once_with(tp, 88)
    consumer.commit.assert_awaited_once_with({tp: 89})
    assert producer.send_and_wait.await_count == 2


@pytest.mark.parametrize("value", [b"[" * 200_000, b"\xff\xfe", b"null", b""])
def test_unreadable_body_goes_to_dlq(value):
    producer = AsyncMock()
    asyncio.run(worker.handle_message(message(value), producer))
    payload = json.loads(producer.send_and_wait.await_args.kwargs["value"])
    assert payload["error_type"] == "PermanentModerationError"
    assert payload["offset"] == 88


@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
def test_relay_finishes_current_event(monkeypatch, sig):
    handlers, actions = {}, []
    producer = AsyncMock()

    async def publish(connection, current):
        actions.append("started")
        handlers[sig](sig, None)
        await asyncio.sleep(0)
        actions.append("finished")
        return True

    producer.stop.side_effect = lambda: actions.append("stopped")
    monkeypatch.setattr(relay.signal, "signal", handlers.__setitem__)
    monkeypatch.setattr(relay, "create_producer", MagicMock(return_value=producer))
    monkeypatch.setattr(relay, "connect_db", MagicMock())
    monkeypatch.setattr(relay, "monitor_outbox", AsyncMock())
    monkeypatch.setattr(relay, "publish_event", publish)
    asyncio.run(asyncio.wait_for(relay.run_relay(), 3))
    assert actions == ["started", "finished", "stopped"]


def test_relay_counts_errors(monkeypatch):
    producer = AsyncMock()
    stop = MagicMock()
    stop.is_set.side_effect = [False, False, True, True]
    monkeypatch.setattr(relay, "create_producer", MagicMock(return_value=producer))
    monkeypatch.setattr(relay, "connect_db", MagicMock())
    monkeypatch.setattr(relay, "publish_event", AsyncMock(side_effect=TimeoutError))
    before = REGISTRY.get_sample_value("relay_errors_total")
    asyncio.run(relay.relay_loop(stop))
    # после сигнала остановки паузы и новой попытки уже нет
    assert REGISTRY.get_sample_value("relay_errors_total") - before == 1
    producer.stop.assert_awaited_once()


def test_invalidate_survives_redis_failure(monkeypatch):
    factory = MagicMock()
    factory.return_value.__aenter__.side_effect = RedisError("offline")
    monkeypatch.setattr(task_repository, "create_redis_client", factory)
    before = REGISTRY.get_sample_value("cache_requests_total", {"result": "error"})
    asyncio.run(task_repository.tasks.invalidate(1))
    after = REGISTRY.get_sample_value("cache_requests_total", {"result": "error"})
    assert after - before == 1


def test_monitor_skips_parallel_run(monkeypatch, tmp_path):
    run = AsyncMock()
    lock = tmp_path / "monitor.lock"
    monkeypatch.setattr(monitor, "LOCK_FILE", lock)
    monkeypatch.setattr(monitor, "run_monitor", run)
    with FileLock(str(lock)):
        monitor.main()
    run.assert_not_awaited()
    monitor.main()
    run.assert_awaited_once()


def test_kafka_clients(monkeypatch):
    producer, consumer = MagicMock(), MagicMock()
    monkeypatch.setattr(kafka, "AIOKafkaProducer", producer)
    monkeypatch.setattr(kafka, "AIOKafkaConsumer", consumer)
    kafka.producer()
    kafka.consumer("topic", group_id="group")
    # acks="all" нужен, чтобы relay отмечал событие только после подтверждения
    assert producer.call_args == call(bootstrap_servers=kafka.KAFKA_SERVER, acks="all")
    assert consumer.call_args == call(
        "topic", bootstrap_servers=kafka.KAFKA_SERVER, group_id="group"
    )


@pytest.mark.parametrize("field", ["seller_id", "item_id"])
@pytest.mark.parametrize("value", [0, -1])
def test_predict_rejects_non_positive_ids(field, value):
    body = {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 1,
        "name": "Phone",
        "description": "Test",
        "category": 1,
        "images_qty": 0,
        field: value,
    }
    response = TestClient(app).post("/predict", json=body)
    assert response.status_code == 400
    assert response.json()["detail"][0]["field"] == f"body.{field}"
