import os
from contextlib import asynccontextmanager
from contextvars import ContextVar

import asyncpg

from observability import metrics

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5435/hw",
)

# Ограничения ожидания в секундах. Без них зависшая база остановила бы и запросы.
CONNECT_TIMEOUT_S = float(os.getenv("DB_CONNECT_TIMEOUT_S", "2"))
POOL_TIMEOUT_S = float(os.getenv("DB_POOL_TIMEOUT_S", "0.5"))
COMMAND_TIMEOUT_S = float(os.getenv("DB_COMMAND_TIMEOUT_S", "2"))
# Очистка и миграции выполняются вне HTTP-запросов, им нужно больше времени.
JOB_COMMAND_TIMEOUT_S = float(os.getenv("DB_JOB_COMMAND_TIMEOUT_S", "60"))

pool = ContextVar("pool", default=None)


class DatabaseUnavailable(Exception):
    pass


def create_pool():
    return asyncpg.create_pool(
        DATABASE_URL, min_size=0, max_size=10, command_timeout=COMMAND_TIMEOUT_S
    )


@asynccontextmanager
async def connect_db():
    current = pool.get()
    try:
        if current is None:  # отдельные скрипты и фоновые процессы
            conn = await asyncpg.connect(
                DATABASE_URL,
                timeout=CONNECT_TIMEOUT_S,
                command_timeout=JOB_COMMAND_TIMEOUT_S,
            )
        else:
            conn = await current.acquire(timeout=POOL_TIMEOUT_S)
    except (TimeoutError, OSError, asyncpg.PostgresError) as exc:
        raise DatabaseUnavailable("PostgreSQL недоступен") from exc

    metrics.busy.inc()
    try:
        yield conn
    finally:
        metrics.busy.dec()
        if current is None:
            await conn.close(timeout=2)
        else:
            await current.release(conn, timeout=2)
