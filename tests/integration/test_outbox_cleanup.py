import asyncio
from uuid import uuid4

import pytest

from clients.postgres.database import connect_db
from jobs.outbox_cleanup import LOCK_ID, cleanup

pytestmark = pytest.mark.integration


def test_cleanup_outbox(db):
    old_id = uuid4()
    recent_id = uuid4()
    unsent_id = uuid4()

    # создаем старое, новое и неотправленное события
    db(
        """
        INSERT INTO outbox
            (event_id, topic, key, payload, created_at, published_at)
        VALUES
            ($1, 'moderation.requests', '1', '{}',
             NOW() - INTERVAL '3 days',
             NOW() - INTERVAL '2 days'),

            ($2, 'moderation.requests', '2', '{}',
             NOW() - INTERVAL '2 hours',
             NOW() - INTERVAL '1 hour'),

            ($3, 'moderation.requests', '3', '{}',
             NOW() - INTERVAL '3 days', NULL)
        """,
        old_id,
        recent_id,
        unsent_id,
    )

    asyncio.run(cleanup())

    rows = db("SELECT event_id FROM outbox")
    remaining_ids = {row["event_id"] for row in rows}

    assert remaining_ids == {recent_id, unsent_id}


def test_cleanup_processed_events(db):
    old_id = uuid4()
    recent_id = uuid4()

    db(
        """
        INSERT INTO processed_events (event_id, processed_at)
        VALUES
            ($1, NOW() - INTERVAL '8 days'),
            ($2, NOW() - INTERVAL '1 day')
        """,
        old_id,
        recent_id,
    )

    asyncio.run(cleanup())

    rows = db("SELECT event_id FROM processed_events")

    assert len(rows) == 1
    assert rows[0]["event_id"] == recent_id


def test_cleanup_locked(db):
    event_id = uuid4()

    db(
        """
        INSERT INTO processed_events (event_id, processed_at)
        VALUES ($1, NOW() - INTERVAL '8 days')
        """,
        event_id,
    )

    async def run_with_lock():
        async with connect_db() as connection:
            # имитируем другой процесс очистки
            locked = await connection.fetchval(
                "SELECT pg_try_advisory_lock($1)",
                LOCK_ID,
            )
            assert locked is True

            try:
                await asyncio.wait_for(cleanup(), timeout=3)
            finally:
                await connection.fetchval(
                    "SELECT pg_advisory_unlock($1)",
                    LOCK_ID,
                )

    asyncio.run(run_with_lock())

    # при занятой блокировке запись должна сохраниться
    rows = db("SELECT event_id FROM processed_events")

    assert len(rows) == 1
    assert rows[0]["event_id"] == event_id


def test_cleanup_empty_tables(db):
    # повторный запуск с пустыми таблицами
    asyncio.run(cleanup())
    asyncio.run(cleanup())

    assert not db("SELECT * FROM outbox")
    assert not db("SELECT * FROM processed_events")
