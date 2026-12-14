from asyncio import sleep
import random

from moderation_repository import get_min_images_for_unverified_seller
from schemas import PredictRequest

def has_violation(ad: PredictRequest) -> bool:
    if ad.is_verified_seller:
        return False

    return ad.images_qty < get_min_images_for_unverified_seller()

async def predict_with_delay(ad: PredictRequest) -> bool:
    # имитируем время работы модели от 100 мс до 6 секунд
    delay = random.uniform(0.1, 6.0)
    await sleep(delay)

    return has_violation(ad)