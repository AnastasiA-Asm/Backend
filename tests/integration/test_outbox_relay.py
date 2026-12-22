import asyncio
import json
from unittest.mock import AsyncMock

import pytest

from clients.postgres.database import connect_db
from workers.outbox_relay import publish_event

pytestmark = pytest.mark.integration


def publish(producer):
    async def run():
        async with connect_db() as conn:
            return await publish_event(conn, producer)

    return asyncio.run(run())


def test_publish_once(db, task_id, item_id):
    producer = AsyncMock()
    (row,) = db("SELECT payload, published_at FROM outbox")
    assert row["published_at"] is None
    assert publish(producer) is True
    producer.send_and_wait.assert_awaited_once()
    args, kwargs = producer.send_and_wait.await_args
    topic = args[0] if args else kwargs["topic"]
    value = args[1] if len(args) > 1 else kwargs["value"]
    assert topic == "moderation.requests"
    assert kwargs["key"] == str(item_id).encode()
    assert json.loads(value) == json.loads(row["payload"])
    published = db("SELECT published_at FROM outbox")[0]["published_at"]
    assert published is not None

    assert publish(producer) is False
    producer.send_and_wait.assert_awaited_once()
    assert db("SELECT published_at FROM outbox")[0]["published_at"] == published


def test_publish_error(db, task_id):
    producer = AsyncMock()
    producer.send_and_wait.side_effect = TimeoutError("broker unavailable")
    with pytest.raises(TimeoutError):
        publish(producer)
    assert db("SELECT published_at FROM outbox")[0]["published_at"] is None
