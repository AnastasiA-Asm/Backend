from pydantic import BaseModel, ConfigDict, Field


class PredictRequest(BaseModel):
    model_config = ConfigDict(strict=True)

    seller_id: int = Field(ge=1)
    is_verified_seller: bool
    item_id: int = Field(ge=1)
    name: str
    description: str
    category: int
    images_qty: int = Field(ge=0)


class AsyncPredictRequest(BaseModel):
    model_config = ConfigDict(strict=True)

    item_id: int = Field(ge=1, le=2_147_483_647)


class AsyncPredictResponse(BaseModel):
    task_id: int
    status: str


class ModerationResultResponse(BaseModel):
    task_id: int
    status: str
    is_violation: bool | None
    error_message: str | None
