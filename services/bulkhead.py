import asyncio
import math
import os
from contextlib import asynccontextmanager

from fastapi import HTTPException

from observability import metrics

MODEL_MAX_CONCURRENCY = int(os.getenv("MODEL_MAX_CONCURRENCY", "32"))
MODEL_QUEUE_TIMEOUT_S = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))
if (
    MODEL_MAX_CONCURRENCY < 0
    or not math.isfinite(MODEL_QUEUE_TIMEOUT_S)
    or MODEL_QUEUE_TIMEOUT_S < 0
):
    raise ValueError("Invalid model concurrency or queue timeout")


class ModelSlots:
    def __init__(self, limit, timeout):
        self.semaphore = asyncio.Semaphore(limit) if limit else None
        self.timeout = timeout

    @asynccontextmanager
    async def slot(self):
        if self.semaphore is not None:
            try:
                async with asyncio.timeout(self.timeout):
                    await self.semaphore.acquire()
            except TimeoutError as error:
                metrics.model_rejected.inc()
                raise HTTPException(
                    503,
                    "Модель занята. Повторите запрос позже",
                    headers={"Retry-After": "1"},
                ) from error
        metrics.model_in_flight.inc()
        try:
            yield
        finally:
            metrics.model_in_flight.dec()
            if self.semaphore is not None:
                self.semaphore.release()
