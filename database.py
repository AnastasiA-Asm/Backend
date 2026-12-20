import os
from contextvars import ContextVar
import metrics
from contextlib import asynccontextmanager

import asyncpg

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5435/hw",
)

pool = ContextVar("pool", default=None)


class DatabaseUnavailable(Exception):
    pass


@asynccontextmanager
async def connect_db():
    current = pool.get()
    try:
        if current is None:  # отдельные скрипты и фоновые процессы
            conn = await asyncpg.connect(DATABASE_URL, timeout=2)
        else:
            conn = await current.acquire(timeout=.5)
    except (TimeoutError, OSError, asyncpg.PostgresError) as exc:
        raise DatabaseUnavailable("PostgreSQL недоступен") from exc

    metrics.busy.inc()
    try:
        yield conn
    finally:
        metrics.busy.dec()
        if current is None:
            await conn.close()
        else:
            await current.release(conn, timeout=2)
