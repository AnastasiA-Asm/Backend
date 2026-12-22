import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call

import pytest
from prometheus_client import REGISTRY

from observability.tracing import from_message, trace_id
from workers import moderation_worker as worker
from workers import outbox_relay as relay


def test_relay_reconnects_and_stops(monkeypatch):
    first, second = AsyncMock(), AsyncMock()
    first.start.side_effect = OSError("offline")
    factory = MagicMock(side_effect=[first, second])
    publish = AsyncMock(side_effect=[True, False])
    pause = AsyncMock(side_effect=[None, asyncio.CancelledError])
    monkeypatch.setattr(relay, "create_producer", factory)
    monkeypatch.setattr(relay, "connect_db", MagicMock())
    monkeypatch.setattr(relay, "publish_event", publish)
    monkeypatch.setattr(relay, "asyncio", SimpleNamespace(sleep=pause))
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(relay.relay_loop())
    first.stop.assert_awaited_once()
    second.start.assert_awaited_once()
    second.stop.assert_awaited_once()
    assert pause.await_args_list == [call(3), call(1)]
    assert publish.await_count == 2


def test_relay_runs_both_jobs(monkeypatch):
    monitor, publish = AsyncMock(), AsyncMock()

    async def turn(stop_event):
        await asyncio.sleep(0)

    publish.side_effect = turn
    monkeypatch.setattr(relay, "monitor_outbox", monitor)
    monkeypatch.setattr(relay, "relay_loop", publish)
    monkeypatch.setattr(relay.signal, "signal", MagicMock())
    asyncio.run(relay.run_relay())
    monitor.assert_awaited_once()
    publish.assert_awaited_once()


def test_monitor_recovers(monkeypatch):
    db = MagicMock()
    db.return_value.__aenter__.return_value.fetchrow = AsyncMock(
        side_effect=[OSError(), {"n": 0, "age": 0}]
    )
    pause = AsyncMock(side_effect=[None, asyncio.CancelledError])
    monkeypatch.setattr(relay, "connect_db", db)
    monkeypatch.setattr(relay, "asyncio", SimpleNamespace(sleep=pause))
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(relay.monitor_outbox())
    assert db.call_count == 2
    assert REGISTRY.get_sample_value("outbox_unpublished") == 0


@pytest.mark.parametrize(
    "body", [[], {"item_id": 0}, {"task_id": True}, {"item_id": 2**31}]
)
def test_bad_event_goes_to_dlq(body, monkeypatch):
    if isinstance(body, dict):
        body = {
            "event_id": "ffb03688-807d-49ae-8218-d7769bef885c",
            "task_id": 1,
            "item_id": 1,
            "created_at": "2026-01-01T10:00:00",
            **body,
        }
    msg = SimpleNamespace(
        headers=[("trace_id", b"bad-event")],
        value=json.dumps(body).encode(),
        topic="test",
        partition=0,
        offset=0,
        key=None,
    )
    producer, process = AsyncMock(), AsyncMock()
    monkeypatch.setattr(worker, "process_event", process)
    before = REGISTRY.get_sample_value("moderation_dlq_total")
    asyncio.run(worker.handle_message(msg, producer))
    process.assert_not_awaited()
    assert REGISTRY.get_sample_value("moderation_dlq_total") - before == 1
    assert producer.send_and_wait.await_args.kwargs["headers"] == msg.headers
    assert trace_id.get() is None


def test_unreadable_header_fallback():
    msg = SimpleNamespace(
        headers=[("other", b"x"), ("trace_id", b"\xff")],
        value=b'{"trace_id":"fallback"}',
    )
    assert from_message(msg) == "fallback"
    msg.value = b"[]"
    assert len(from_message(msg)) == 32
