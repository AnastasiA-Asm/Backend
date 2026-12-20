import asyncio
import time
import asyncpg
import database
import metrics
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST
from fastapi import Response
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from moderation_router import router
from redis_storage import create_redis_client

@asynccontextmanager
async def lifespan(app: FastAPI):
    # создаём клиент Redis при запуске приложения
    app.state.redis = create_redis_client()
    app.state.pool = await asyncpg.create_pool(database.DATABASE_URL, min_size=0, max_size=10)

    try:
        yield
    finally:
        # закрываем соединения при остановке приложения
        await app.state.redis.aclose()
        await app.state.pool.close()

app = FastAPI(lifespan=lifespan)
app.include_router(router)

@app.exception_handler(RequestValidationError)
async def handle_validation_error(
    request: Request, error: RequestValidationError
) -> JSONResponse:
    details = [
        {
            "field": ".".join(str(part) for part in issue["loc"]),
            "message": issue["msg"],
        }
        for issue in error.errors()
    ]
    return JSONResponse(status_code=400, content={"detail": details})

@app.get("/")
async def root():
    return {"message": "Hello World"}

@app.middleware("http")
async def observe(request: Request, call_next):
    token = database.pool.set(getattr(request.app.state, "pool", None))
    track = request.url.path not in {"/metrics", "/health/live", "/health/ready"}
    start = time.perf_counter()
    status = 500
    if track:
        metrics.active.inc()
    try:
        response = await call_next(request)
        status = response.status_code
        return response
    finally:
        database.pool.reset(token)
        if track:
            metrics.active.dec()
            path = getattr(request.scope.get("route"), "path", "unmatched")
            metrics.requests.labels(request.method, path, str(status)).inc()
            metrics.duration.labels(request.method, path).observe(time.perf_counter() - start)


@app.exception_handler(database.DatabaseUnavailable)
async def unavailable(request, error):
    return JSONResponse({"detail": "PostgreSQL недоступен"}, status_code=503)


@app.get("/metrics", include_in_schema=False)
async def export():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.get("/health/live")
async def live():
    return {"status": "ok"}


@app.get("/health/ready")
async def ready(request: Request):
    try:
        async with asyncio.timeout(1):
            async with database.connect_db() as conn:
                await conn.fetchval("SELECT 1")
    except (database.DatabaseUnavailable, asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError):
        return JSONResponse({"status": "unavailable", "dependency": "postgres"}, status_code=503)
    try:
        async with asyncio.timeout(.4):
            await request.app.state.redis.ping()
    except Exception:
        return {"status": "degraded", "dependency": "redis"}
    return {"status": "ok"}
