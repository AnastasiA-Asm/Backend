import logging

from typing import Annotated

from fastapi import (
    APIRouter,
    HTTPException,
    Path,
    Query,
    BackgroundTasks,
    Request,
)

from audit_log import write_prediction
from redis.exceptions import RedisError

import moderation_service
from database import connect_db
from item_repository import (
    get_prediction_data,
    close_item,
)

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
async def predict(
    ad: PredictRequest,
    background_tasks: BackgroundTasks,
) -> bool:
    try:
        result = await moderation_service.predict_with_delay(ad)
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

    result = await moderation_service.predict_with_delay(ad)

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
    request: Request,
) -> ModerationResultResponse:

    result = await get_moderation_result(
        request.app.state.redis,
        task_id,
    )

    if result is None:
        raise HTTPException(
            status_code=404,
            detail="Задача не найдена",
        )

    return ModerationResultResponse(**result)

@router.post("/close", response_model=bool)
async def close(
    item_id: Annotated[int, Query(ge=1, le=2_147_483_647)],
    request: Request,
) -> bool:
    try:
        async with connect_db() as connection:
            closed = await close_item(
                connection,
                request.app.state.redis,
                item_id,
            )

    except RedisError as error:
        logger.exception("Не удалось очистить кэш объявления")
        raise HTTPException(
            status_code=503,
            detail="Не удалось закрыть объявление",
        ) from error

    if not closed:
        raise HTTPException(
            status_code=404,
            detail="Объявление не найдено",
        )

    return True