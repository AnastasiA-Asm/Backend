"""Создание схемы и обновление существующей базы."""

import asyncio
from pathlib import Path

from clients.postgres.database import connect_db

MIGRATIONS = Path(__file__).resolve().parents[1] / "db" / "migrations"


async def migrate(conn):
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(604002)")
        if await conn.fetchval("SELECT to_regclass('advertisements') IS NOT NULL"):
            return
        for version, tables in [
            ("V0001", ("users", "items")),
            ("V0002", ("moderation_results", "processed_events", "outbox")),
        ]:
            present = [
                await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", t)
                for t in tables
            ]
            if all(present):
                continue
            if any(present):
                raise RuntimeError(
                    f"Неполная схема {version}. Проверьте таблицы {tables}"
                )
            (sql,) = MIGRATIONS.glob(version + "__*.sql")
            await conn.execute(sql.read_text(encoding="utf-8-sig"))
        if not await conn.fetchval("""
            SELECT EXISTS (SELECT 1 FROM pg_attribute
            WHERE attrelid = 'items'::regclass AND attname = 'is_closed' AND NOT attisdropped)
        """):
            (sql,) = MIGRATIONS.glob("V0003__*.sql")
            await conn.execute(sql.read_text(encoding="utf-8-sig"))
        (sql,) = MIGRATIONS.glob("V0004__*.sql")
        await conn.execute(sql.read_text(encoding="utf-8-sig"))


async def main():
    async with connect_db() as conn:
        await migrate(conn)
    print("Схема PostgreSQL готова")


if __name__ == "__main__":
    asyncio.run(main())
