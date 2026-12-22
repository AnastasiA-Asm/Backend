import asyncio
import logging
import time
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from clients.postgres import database
from clients.redis.redis_storage import create_redis_client
from observability import metrics
from observability.tracing import configure_logs, trace
from routes.moderation_router import router
from services import bulkhead


@asynccontextmanager
async def lifespan(app: FastAPI):
    if not getattr(app.state, "logs_configured", False):
        configure_logs("api")
    app.state.slots = bulkhead.ModelSlots(
        bulkhead.MODEL_MAX_CONCURRENCY, bulkhead.MODEL_QUEUE_TIMEOUT_S
    )
    # создаём клиент Redis при запуске приложения
    app.state.redis = create_redis_client()
    app.state.pool = await database.create_pool()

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
    return {"service": "moderation", "docs": "/docs"}


@app.middleware("http")
async def observe(request: Request, call_next):
    with trace(request.headers.get("X-Request-ID")) as current:
        try:
            response = await observe_request(request, call_next)
        except Exception:
            logging.getLogger(__name__).exception("Ошибка обработки запроса")
            response = JSONResponse(
                {"detail": "Internal Server Error"}, status_code=500
            )
        response.headers["X-Request-ID"] = current
        route = getattr(request.scope.get("route"), "path", "unmatched")
        logging.getLogger(__name__).info(
            "%s %s %s", request.method, route, response.status_code
        )
        return response


async def observe_request(request, call_next):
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
            metrics.duration.labels(request.method, path).observe(
                time.perf_counter() - start
            )


@app.exception_handler(database.DatabaseUnavailable)
@app.exception_handler(asyncpg.PostgresConnectionError)
@app.exception_handler(asyncpg.OperatorInterventionError)
@app.exception_handler(asyncpg.InterfaceError)
@app.exception_handler(TimeoutError)
async def unavailable(request, error):
    # Сюда попадают и отказ при подключении, и обрыв во время запроса.
    logging.getLogger(__name__).warning("PostgreSQL недоступен: %r", error)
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
    except (
        database.DatabaseUnavailable,
        asyncpg.PostgresError,
        asyncpg.InterfaceError,
        OSError,
        TimeoutError,
    ):
        return JSONResponse(
            {"status": "unavailable", "dependency": "postgres"}, status_code=503
        )
    try:
        async with asyncio.timeout(0.4):
            await request.app.state.redis.ping()
    except Exception:
        return {"status": "degraded", "dependency": "redis"}
    return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn

    configure_logs("api")
    app.state.logs_configured = True
    uvicorn.run(app, host="0.0.0.0", port=8000, log_config=None, access_log=False)
