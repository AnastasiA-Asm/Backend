import logging

from typing import Annotated

from fastapi import APIRouter, HTTPException, Path, Query, BackgroundTasks

from audit_log import write_prediction

import moderation_service
from database import connect_db
from item_repository import get_prediction_data

from schemas import (
    PredictRequest,
    AsyncPredictRequest,
    AsyncPredictResponse,
    ModerationResultResponse,
)

from task_repository import (
    create_moderation_task,
    get_moderation_result,
)

router = APIRouter()
logger = logging.getLogger(__name__)

@router.post("/predict", response_model=bool)
def predict(
    ad: PredictRequest,
    background_tasks: BackgroundTasks,
) -> bool:
    try:
        result = moderation_service.has_violation(ad)
    except Exception as error:
        logger.exception("Moderation prediction failed")
        raise HTTPException(
            status_code=500,
            detail="Не удалось проверить объявление",
        ) from error

    # записываем результат в фоне
    background_tasks.add_task(
        write_prediction, ad.item_id, result, "/predict"
    )

    return result
        
@router.get("/simple_predict", response_model=bool)
async def simple_predict(
    item_id: Annotated[int, Query(ge=1, le=2_147_483_647)],
    background_tasks: BackgroundTasks,
) -> bool:
    async with connect_db() as connection:
        ad = await get_prediction_data(connection, item_id)

    if ad is None:
        raise HTTPException(
            status_code=404,
            detail="Объявление не найдено",
        )

    result = moderation_service.has_violation(ad)

    # записываем результат в фоне
    background_tasks.add_task(
        write_prediction, item_id, result, "/simple_predict"
    )

    return result

@router.post("/async_predict", response_model=AsyncPredictResponse)
async def async_predict(
    request: AsyncPredictRequest,
) -> AsyncPredictResponse:
    async with connect_db() as connection:
        task_id = await create_moderation_task(
            connection,
            request.item_id,
        )

    if task_id is None:
        raise HTTPException(
            status_code=404,
            detail="Объявление не найдено",
        )

    return AsyncPredictResponse(
        task_id=task_id,
        status="pending",
    )
    
@router.get(
    "/moderation_result/{task_id}",
    response_model=ModerationResultResponse,
)
async def moderation_result(
    task_id: Annotated[int, Path(ge=1, le=2_147_483_647)],
) -> ModerationResultResponse:
    async with connect_db() as connection:
        result = await get_moderation_result(connection, task_id)

    if result is None:
        raise HTTPException(
            status_code=404,
            detail="Задача не найдена",
        )

    return ModerationResultResponse(**dict(result))