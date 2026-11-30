import logging

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query

import moderation_service
from database import connect_db
from item_repository import get_prediction_data
from schemas import PredictRequest

router = APIRouter()
logger = logging.getLogger(__name__)

@router.post("/predict", response_model=bool)
def predict(ad: PredictRequest) -> bool:
    try:
        return moderation_service.has_violation(ad)
    except Exception as error:
        logger.exception("Moderation prediction failed")
        raise HTTPException(
            status_code=500,
            detail="Не удалось проверить объявление",
        ) from error
        
@router.get("/simple_predict", response_model=bool)
async def simple_predict(
    item_id: Annotated[int, Query(ge=1, le=2_147_483_647)],
) -> bool:
    async with connect_db() as connection:
        ad = await get_prediction_data(connection, item_id)

    if ad is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")

    return moderation_service.has_violation(ad)