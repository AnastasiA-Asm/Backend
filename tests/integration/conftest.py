import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from clients.postgres import database
from main import app
from observability import audit_log


@pytest.fixture
def sql():
    # Каждый вызов открывает соединение в своём цикле событий.
    async def query(statement, *args):
        async with database.connect_db() as conn:
            return await conn.fetch(statement, *args)

    def execute(statement, *args):
        return asyncio.run(query(statement, *args))

    return execute


@pytest.fixture(autouse=True)
def audit_file(tmp_path, monkeypatch):
    path = tmp_path / "logs" / "predictions.jsonl"
    monkeypatch.setattr(audit_log, "AUDIT_LOG", path)
    return path


@pytest.fixture(scope="module")
def schema():
    name = "test_moderation_" + uuid4().hex
    migrations = Path(__file__).resolve().parents[2] / "db" / "migrations"

    async def prepare():
        async with database.connect_db() as conn:
            async with conn.transaction():
                await conn.execute(f"CREATE SCHEMA {name}")
                await conn.execute(f"SET LOCAL search_path TO {name}")
                for version in ("V0001", "V0002", "V0003", "V0004"):
                    (file,) = migrations.glob(version + "__*.sql")
                    await conn.execute(file.read_text(encoding="utf-8-sig"))

    async def cleanup():
        async with database.connect_db() as conn:
            await conn.execute(f"DROP SCHEMA {name} CASCADE")

    asyncio.run(prepare())
    try:
        yield name
    finally:
        asyncio.run(cleanup())


@pytest.fixture
def db(schema, sql, monkeypatch):
    url = database.DATABASE_URL
    separator = "&" if "?" in url else "?"
    monkeypatch.setattr(
        database, "DATABASE_URL", url + separator + "search_path=" + schema
    )
    assert sql("SELECT current_schema() AS name")[0]["name"] == schema
    # Очищаем только таблицы в созданной тестовой схеме.
    sql(f"""TRUNCATE {schema}.processed_events, {schema}.outbox,
            {schema}.moderation_results, {schema}.advertisements, {schema}.users""")
    return sql


@pytest.fixture
def client(db):
    with TestClient(app) as session:
        yield session


@pytest.fixture
def item_id(db):
    rows = db("""
        WITH seller AS (
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ('Test', 'Seller', FALSE, 0) RETURNING id
        )
        INSERT INTO advertisements (user_id, name, description, category, images_qty)
        SELECT id, 'Phone', 'Test description', 1, 0 FROM seller
        RETURNING id
    """)
    return rows[0]["id"]


@pytest.fixture
def task_id(client, item_id):
    response = client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code in (200, 201, 202), response.text
    data = response.json()
    assert data["status"] == "pending"
    assert type(data["task_id"]) is int and data["task_id"] > 0
    return data["task_id"]


@pytest.fixture
def message(task_id, db):
    (row,) = db("SELECT topic, key, payload FROM outbox")
    assert json.loads(row["payload"])["task_id"] == task_id
    return SimpleNamespace(
        topic=row["topic"],
        key=row["key"].encode(),
        value=row["payload"].encode(),
        partition=1,
        offset=7,
    )
