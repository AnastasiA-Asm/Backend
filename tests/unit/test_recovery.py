import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import pytest
from redis.exceptions import RedisError

from jobs import moderation_monitor as monitor
from repositories import task_repository as repo
from repositories.item_repository import ItemRepository
from workers import moderation_worker as worker


@pytest.mark.parametrize("failed", [True, False])
def test_task_invalidates_after_commit(monkeypatch, failed):
    db = MagicMock()
    conn = MagicMock()
    db.return_value.__aenter__.return_value = conn
    monkeypatch.setattr(repo, "connect_db", db)
    monkeypatch.setattr(repo, "create_redis_client", MagicMock())
    storage = AsyncMock()
    cache = AsyncMock()
    tasks = repo.TaskRepository(storage, lambda _: cache)
    if failed:
        error = ValueError("test")
        asyncio.run(tasks.fail(31, error))
        storage.fail.assert_awaited_once_with(conn, 31, error)
    else:
        event = uuid4()
        asyncio.run(tasks.complete(event, 31, 42, False))
        storage.complete.assert_awaited_once_with(conn, event, 31, 42, False)
    cache.delete.assert_awaited_once_with(31)


@pytest.mark.parametrize("ids", [[], [9], [5, 11, 17], None])
def test_close_invalidates_matching_tasks(ids):
    storage = AsyncMock()
    storage.close.return_value = ids
    cache = AsyncMock()
    items = ItemRepository(storage, lambda _: cache)
    closed = asyncio.run(items.close_item(MagicMock(), Mock(), 42))
    assert closed is (ids is not None)
    if ids is None:
        cache.delete_item.assert_not_awaited()
    else:
        cache.delete_item.assert_awaited_once_with(42, ids)


def test_close_propagates_redis_error():
    cache = AsyncMock()
    cache.delete_item.side_effect = RedisError()
    with pytest.raises(RedisError):
        asyncio.run(
            ItemRepository(AsyncMock(), lambda _: cache).close_item(
                MagicMock(), Mock(), 8
            )
        )


def message():
    data = dict(
        event_id=str(uuid4()), task_id=42, item_id=3, created_at="2026-12-01T10:00:00"
    )
    return SimpleNamespace(
        value=json.dumps(data).encode(),
        key=b"3",
        topic=worker.TOPIC,
        offset=88,
        partition=1,
    )


def test_database_outage_then_recovery(monkeypatch):
    msg = message()
    tp = worker.TopicPartition(msg.topic, msg.partition)
    consumer = MagicMock()
    consumer.assignment.return_value = {tp}
    producer = AsyncMock()
    process = AsyncMock(side_effect=[worker.DatabaseRetry("offline")] * 3 + [None])
    monkeypatch.setattr(worker, "process_event", process)
    monkeypatch.setattr(worker, "backoff_delay", lambda _: 0)

    async def run():
        stop = asyncio.Event()

        async def poll(**kwargs):
            if process.await_count:
                consumer.seek.assert_called_once_with(tp, 88)
                consumer.commit.assert_not_awaited()
            return {tp: [msg]}

        consumer.getmany = AsyncMock(side_effect=poll)
        consumer.commit = AsyncMock(side_effect=lambda _: stop.set())
        await asyncio.wait_for(worker.consume_messages(consumer, producer, stop), 2)
        consumer.commit.assert_awaited_once_with({tp: 89})

    asyncio.run(run())
    assert process.await_count == 4
    producer.send_and_wait.assert_not_awaited()


def test_no_dlq_when_failed_state_not_saved(monkeypatch):
    monkeypatch.setattr(
        worker,
        "process_event",
        AsyncMock(side_effect=worker.PermanentModerationError()),
    )
    monkeypatch.setattr(
        worker, "mark_task_failed", AsyncMock(side_effect=worker.DatabaseUnavailable())
    )
    producer = AsyncMock()
    with pytest.raises(worker.DatabaseUnavailable):
        asyncio.run(worker.handle_message(message(), producer))
    producer.send_and_wait.assert_not_awaited()


@pytest.mark.parametrize("broken", [False, True])
def test_queue_monitor(monkeypatch, tmp_path, broken):
    log = tmp_path / "monitor.jsonl"
    monkeypatch.setattr(monitor, "LOG_FILE", log)
    monkeypatch.setattr(
        monitor,
        "get_metrics",
        AsyncMock(
            return_value={"pending": 3},
            side_effect=OSError("offline") if broken else None,
        ),
    )
    asyncio.run(monitor.run_monitor())
    record = json.loads(log.read_text())
    assert record["ok"] is not broken
    assert record.get("error") == "offline" if broken else record["pending"] == 3


@pytest.mark.parametrize("permanent,attempts", [(True, 1), (False, 3)])
def test_retry_limit_and_dlq(monkeypatch, permanent, attempts):
    error = (
        worker.PermanentModerationError
        if permanent
        else worker.TemporaryModerationError
    )
    process = AsyncMock(side_effect=error("model failure"))
    failed = AsyncMock()
    monkeypatch.setattr(worker, "process_event", process)
    monkeypatch.setattr(worker, "mark_task_failed", failed)
    monkeypatch.setattr(worker, "backoff_delay", lambda _: 0)
    producer = AsyncMock()
    asyncio.run(worker.handle_message(message(), producer))
    assert process.await_count == attempts
    failed.assert_awaited_once()
    assert failed.await_args.args[0] == 42
    payload = json.loads(producer.send_and_wait.await_args.kwargs["value"])
    assert payload["attempts"] == attempts
    assert payload["original_message"]["task_id"] == 42


def test_database_unavailable_is_retryable(monkeypatch):
    db = MagicMock()
    db.return_value.__aenter__.side_effect = worker.DatabaseUnavailable()
    monkeypatch.setattr(worker, "connect_db", db)
    with pytest.raises(worker.DatabaseRetry):
        asyncio.run(worker.process_event(uuid4(), 1, 2))


@pytest.mark.parametrize(
    "attempt, base",
    [
        (0, 1),
        (1, 2),
        (2, 4),
        (3, 8),
        (4, 10),
        (5, 10),
        (10, 10),
    ],
)
def test_backoff(attempt, base):
    assert base <= worker.backoff_delay(attempt) <= base + 0.5
