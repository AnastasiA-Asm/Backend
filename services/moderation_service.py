import asyncio
import os
import random
from asyncio import sleep

from models.schemas import PredictRequest
from observability import metrics
from repositories.moderation_repository import get_min_images_for_unverified_seller

MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", ".1"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", ".3"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))


class ModelError(Exception):
    pass


def has_violation(ad: PredictRequest) -> bool:
    if ad.is_verified_seller:
        return False

    return ad.images_qty < get_min_images_for_unverified_seller()


async def predict_with_delay(ad: PredictRequest) -> bool:
    with metrics.model_time.time():
        try:
            async with asyncio.timeout(MODEL_TIMEOUT_S):
                await sleep(random.uniform(MODEL_DELAY_MIN_S, MODEL_DELAY_MAX_S))
                if random.random() < MODEL_FAILURE_RATE:
                    raise ModelError("Сбой модели")
                result = has_violation(ad)
        except TimeoutError as exc:
            metrics.predictions.labels("timeout").inc()
            raise TimeoutError("Модель не успела ответить") from exc
        except Exception:
            metrics.predictions.labels("error").inc()
            raise
        metrics.predictions.labels("violation" if result else "ok").inc()
        return result
