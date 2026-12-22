import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from clients.postgres.database import connect_db
from observability.tracing import trace_id
from workers import moderation_worker as worker
from workers.outbox_relay import publish_event


@pytest.mark.integration
@pytest.mark.parametrize("provided", [True, False])
def test_pipeline(client, db, item_id, provided, monkeypatch):
    headers = {"X-Request-ID": "my-trace"} if provided else {}
    response = client.post("/async_predict", headers=headers, json={"item_id": item_id})
    key = response.headers["X-Request-ID"]
    assert key
    if provided:
        assert key == "my-trace"
    (row,) = db("SELECT payload FROM outbox")
    assert json.loads(row["payload"])["trace_id"] == key
    producer = AsyncMock()

    async def run():
        async with connect_db() as conn:
            assert await publish_event(conn, producer)
        kwargs = producer.send_and_wait.await_args.kwargs
        assert dict(kwargs["headers"])["trace_id"].decode() == key

        async def process(*args):
            assert trace_id.get() == key

        monkeypatch.setattr(worker, "process_event", process)
        await worker.handle_message(SimpleNamespace(**kwargs), producer)
        assert trace_id.get() is None

    asyncio.run(run())


@pytest.mark.integration
def test_same_event_in_two_workers(db, message, monkeypatch):
    from uuid import UUID

    from prometheus_client import REGISTRY

    from services import moderation_service

    data = json.loads(message.value)
    args = UUID(data["event_id"]), data["task_id"], data["item_id"]

    async def run():
        barrier = asyncio.Barrier(2)

        async def predict(ad):
            await asyncio.wait_for(barrier.wait(), timeout=5)
            return True

        monkeypatch.setattr(moderation_service, "predict_with_delay", predict)
        await asyncio.gather(worker.process_event(*args), worker.process_event(*args))

    def count(status):
        return REGISTRY.get_sample_value(
            "moderation_messages_total", {"status": status}
        )

    completed, duplicate = count("completed"), count("duplicate")
    asyncio.run(run())
    assert count("completed") - completed == 1
    assert count("duplicate") - duplicate == 1
    assert len(db("SELECT * FROM processed_events")) == 1


@pytest.mark.integration
@pytest.mark.parametrize("missing", ["item", "task"])
def test_missing_record_does_not_commit_event(db, message, missing):
    from uuid import UUID

    data = json.loads(message.value)
    if missing == "item":
        db("UPDATE advertisements SET is_closed=true")
    else:
        db("DELETE FROM moderation_results")
    with pytest.raises(worker.PermanentModerationError):
        asyncio.run(
            worker.process_event(
                UUID(data["event_id"]), data["task_id"], data["item_id"]
            )
        )
    assert not db("SELECT * FROM processed_events")
