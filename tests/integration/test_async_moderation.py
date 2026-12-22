import asyncio
import json
from datetime import datetime

import asyncpg
import pytest

from clients.postgres.database import connect_db
from observability import audit_log
from repositories import task_repository

pytestmark = pytest.mark.integration


def test_task_and_outbox(db, task_id, item_id):
    (task,) = db("SELECT * FROM moderation_results")
    assert (task["id"], task["item_id"], task["status"]) == (
        task_id,
        item_id,
        "pending",
    )
    (event,) = db("SELECT * FROM outbox")
    assert event["topic"] == "moderation.requests"
    assert event["key"] == str(item_id)
    assert event["published_at"] is None
    data = json.loads(event["payload"])
    assert data["event_id"] == str(event["event_id"])
    assert data["task_id"] == task_id
    assert data["item_id"] == item_id
    datetime.fromisoformat(data["created_at"])


def test_missing_item(client, db, item_id):
    db("DELETE FROM advertisements WHERE id = $1", item_id)
    assert client.post("/async_predict", json={"item_id": item_id}).status_code == 404
    assert not db("SELECT * FROM moderation_results")
    assert not db("SELECT * FROM outbox")


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"item_id": None},
        {"item_id": 0},
        {"item_id": -1},
        {"item_id": 2147483648},
        {"item_id": "abc"},
        {"item_id": True},
    ],
)
def test_bad_item(client, db, body):
    assert client.post("/async_predict", json=body).status_code == 400
    assert not db("SELECT * FROM moderation_results")
    assert not db("SELECT * FROM outbox")


@pytest.mark.parametrize(
    "status, result, error",
    [
        ("pending", None, None),
        ("completed", True, None),
        ("completed", False, None),
        ("failed", None, "model error"),
    ],
)
def test_result(client, db, task_id, status, result, error):
    db(
        """UPDATE moderation_results SET status=$1, is_violation=$2,
          error_message=$3 WHERE id=$4""",
        status,
        result,
        error,
        task_id,
    )
    response = client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id,
        "status": status,
        "is_violation": result,
        "error_message": error,
    }


def test_missing_task(client):
    assert client.get("/moderation_result/1").status_code == 404


@pytest.mark.parametrize("value", [0, -1, 2147483648, "abc"])
def test_bad_task(client, value):
    assert client.get(f"/moderation_result/{value}").status_code == 400


def test_rollback(db, item_id):
    # Запрещаем вставку события только в тестовой схеме.
    db("ALTER TABLE outbox ADD CONSTRAINT reject_event CHECK (false)")

    async def create():
        async with connect_db() as conn:
            await task_repository.create_moderation_task(conn, item_id)

    try:
        with pytest.raises(asyncpg.CheckViolationError):
            asyncio.run(create())
        assert not db("SELECT * FROM moderation_results")
        assert not db("SELECT * FROM outbox")
    finally:
        db("ALTER TABLE outbox DROP CONSTRAINT reject_event")


@pytest.mark.parametrize("endpoint", ["/predict", "/simple_predict"])
@pytest.mark.parametrize("broken_log", [False, True])
def test_audit(
    client, item_id, endpoint, broken_log, audit_file, monkeypatch, tmp_path
):
    if broken_log:
        # Попытка открыть папку как файл вызовет OSError.
        monkeypatch.setattr(audit_log, "AUDIT_LOG", tmp_path)
    if endpoint == "/simple_predict":
        response = client.get(endpoint, params={"item_id": item_id})
    else:
        response = client.post(
            endpoint,
            json={
                "seller_id": 42,
                "is_verified_seller": False,
                "item_id": item_id,
                "name": "Phone",
                "description": "Test description",
                "category": 1,
                "images_qty": 0,
            },
        )
    assert response.status_code == 200
    assert response.json() is True
    if broken_log:
        assert not audit_file.exists()
        return
    (line,) = audit_file.read_text(encoding="utf-8").splitlines()
    data = json.loads(line)
    datetime.fromisoformat(data["timestamp"])
    assert data["item_id"] == item_id
    assert data["endpoint"] == endpoint
    assert data["is_violation"] is True
