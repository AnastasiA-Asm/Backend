from prometheus_client import REGISTRY
import asyncio
import json
from datetime import datetime
from unittest.mock import AsyncMock, Mock

import pytest
from aiokafka import TopicPartition

import moderation_service
from jobs import moderation_worker as worker


@pytest.fixture
def producer():
    return AsyncMock()


@pytest.fixture
def sleep(monkeypatch):
    delay = AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", delay)
    return delay


def result(db):
    task, = db("SELECT * FROM moderation_results")
    return task


@pytest.mark.integration
def test_duplicate(db, message, producer, monkeypatch):
    def messages(status):
        return REGISTRY.get_sample_value("moderation_messages_total", {"status": status})

    completed = messages("completed")
    duplicates = messages("duplicate")
    observations = REGISTRY.get_sample_value("moderation_task_e2e_seconds_count")
    predict = Mock(wraps=moderation_service.has_violation)
    monkeypatch.setattr(moderation_service, "has_violation", predict)
    for _ in range(2):
        asyncio.run(worker.handle_message(message, producer))
    predict.assert_called_once()
    assert messages("completed") - completed == 1
    assert messages("duplicate") - duplicates == 1
    assert REGISTRY.get_sample_value("moderation_task_e2e_seconds_count") - observations == 1
    event, = db("SELECT event_id FROM processed_events")
    assert str(event["event_id"]) == json.loads(message.value)["event_id"]
    assert result(db)["status"] == "completed"
    assert result(db)["is_violation"] is True
    producer.send_and_wait.assert_not_awaited()


@pytest.mark.integration
def test_retry_success(db, message, producer, sleep, monkeypatch):
    before = REGISTRY.get_sample_value("moderation_retries_total")
    original = worker.process_event
    calls = 0

    async def temporary_failure(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls < 3:
            raise worker.TemporaryModerationError("timeout")
        return await original(*args, **kwargs)

    monkeypatch.setattr(worker, "process_event", temporary_failure)
    asyncio.run(worker.handle_message(message, producer))
    assert REGISTRY.get_sample_value("moderation_retries_total") - before == 2
    assert calls == 3
    assert sleep.await_count == 2
    assert result(db)["status"] == "completed"
    assert result(db)["error_message"] is None
    producer.send_and_wait.assert_not_awaited()


@pytest.mark.parametrize("error_type, attempts", [
    (worker.PermanentModerationError, 1),
    (worker.TemporaryModerationError, 3),
])
@pytest.mark.integration
def test_dlq(db, message, producer, sleep, monkeypatch, error_type, attempts):
    before = REGISTRY.get_sample_value("moderation_dlq_total")
    process = AsyncMock(side_effect=error_type("test failure"))
    monkeypatch.setattr(worker, "process_event", process)
    asyncio.run(worker.handle_message(message, producer))
    assert REGISTRY.get_sample_value("moderation_dlq_total") - before == 1
    assert process.await_count == attempts
    assert sleep.await_count == attempts - 1
    task = result(db)
    assert task["status"] == "failed"
    assert "test failure" in task["error_message"]
    producer.send_and_wait.assert_awaited_once()
    args, kwargs = producer.send_and_wait.await_args
    topic = args[0] if args else kwargs["topic"]
    value = args[1] if len(args) > 1 else kwargs["value"]
    assert topic == "moderation.requests.dlq"
    assert kwargs["key"] == message.key
    data = json.loads(value)
    assert data["original_message"] == json.loads(message.value)
    assert data["error_type"] == error_type.__name__
    assert "test failure" in data["error_message"]
    assert data["attempts"] == attempts
    assert data["topic"] == message.topic
    assert data["partition"] == message.partition
    assert data["offset"] == message.offset
    datetime.fromisoformat(data["failed_at"])


@pytest.mark.parametrize("attempt, base", [
    (0, 1), (1, 2), (2, 4), (3, 8), (4, 10), (5, 10), (10, 10),
])
def test_backoff(attempt, base):
    assert base <= worker.backoff_delay(attempt) <= base + 0.5


@pytest.mark.parametrize("failed", [False, True])
@pytest.mark.integration
def test_commit_after_processing(db, message, producer, monkeypatch, failed):
    if failed:
        process = AsyncMock(side_effect=worker.PermanentModerationError("bad item"))
        monkeypatch.setattr(worker, "process_event", process)

    async def run():
        stop = asyncio.Event()
        consumer = AsyncMock()
        partition = TopicPartition(message.topic, message.partition)
        consumer.getmany.side_effect = [{partition: [message]}]

        async def commit(offsets):
            assert offsets == {partition: message.offset + 1}
            if failed:
                producer.send_and_wait.assert_awaited_once()
            stop.set()

        consumer.commit.side_effect = commit
        await asyncio.wait_for(worker.consume_messages(consumer, producer, stop), 5)
        consumer.commit.assert_awaited_once()

    asyncio.run(run())
    assert result(db)["status"] == ("failed" if failed else "completed")


@pytest.mark.integration
def test_worker_timeout(db, message, monkeypatch):
    from uuid import UUID

    data = json.loads(message.value)
    monkeypatch.setattr(moderation_service, "predict_with_delay", AsyncMock(side_effect=TimeoutError))
    with pytest.raises(worker.TemporaryModerationError):
        asyncio.run(worker.process_event(UUID(data["event_id"]), data["task_id"], data["item_id"]))
    assert not db("SELECT * FROM processed_events")
    assert result(db)["status"] == "pending"
