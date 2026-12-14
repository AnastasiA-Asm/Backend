import asyncio
import asyncpg
import pytest
from fastapi.testclient import TestClient

from database import connect_db
from item_repository import create_item, get_prediction_data
from main import app
from moderation_repository import get_min_images_for_unverified_seller
from user_repository import create_user

@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client

@pytest.fixture
def ads():
    async def prepare():
        async with connect_db() as connection:
            async with connection.transaction():
                user_id = await create_user(
                    connection,
                    first_name="Test",
                    last_name="Seller",
                    is_verified=False,
                    violations_qty=0,
                )

                item_ids = []
                min_images = get_min_images_for_unverified_seller()
                for images_qty in (0, min_images, 0):
                    item_id = await create_item(
                        connection,
                        user_id=user_id,
                        name="Test item",
                        description="Test description",
                        category=1,
                        images_qty=images_qty,
                    )
                    item_ids.append(item_id)

                violation_id, valid_id, missing_id = item_ids
                await connection.execute(
                    "DELETE FROM items WHERE id = $1", missing_id
                )

        return user_id, violation_id, valid_id, missing_id

    async def cleanup(user_id):
        async with connect_db() as connection:
            async with connection.transaction():
                await connection.execute(
                    "DELETE FROM items WHERE user_id = $1", user_id
                )
                await connection.execute(
                    "DELETE FROM users WHERE id = $1", user_id
                )

    data = asyncio.run(prepare())
    try:
        yield data
    finally:
        asyncio.run(cleanup(data[0]))

@pytest.mark.integration
def test_create_user_and_item(ads):
    user_id, violation_id, _, _ = ads

    async def read_ad():
        async with connect_db() as connection:
            return await get_prediction_data(connection, violation_id)

    ad = asyncio.run(read_ad())

    assert ad is not None
    assert ad.seller_id == user_id
    assert ad.is_verified_seller is False
    assert ad.item_id == violation_id
    assert ad.name == "Test item"
    assert ad.images_qty == 0

@pytest.mark.integration
def test_simple_predict_with_violation(client, ads):
    _, violation_id, _, _ = ads

    response = client.get("/simple_predict", params={"item_id": violation_id})

    assert response.status_code == 200
    assert response.json() is True

@pytest.mark.integration
def test_simple_predict_without_violation(client, ads):
    _, _, valid_id, _ = ads

    response = client.get("/simple_predict", params={"item_id": valid_id})

    assert response.status_code == 200
    assert response.json() is False

@pytest.mark.integration
def test_simple_predict_missing_item(client, ads):
    _, _, _, missing_id = ads

    response = client.get("/simple_predict", params={"item_id": missing_id})

    assert response.status_code == 404
    assert response.json()["detail"] == "Объявление не найдено"

@pytest.mark.parametrize("item_id", [None, "abc", 0, -1, 2_147_483_648])
def test_simple_predict_invalid_id(client, item_id):
    params = {} if item_id is None else {"item_id": item_id}

    response = client.get("/simple_predict", params=params)

    assert response.status_code == 400
    
@pytest.mark.integration
def test_create_item_with_missing_user():
    async def create_ad():
        async with connect_db() as connection:
            async with connection.transaction():
                user_id = await create_user(
                    connection,
                    first_name="Test",
                    last_name="Seller",
                    is_verified=False,
                    violations_qty=0,
                )

                # удаляем продавца перед созданием объявления
                await connection.execute(
                    "DELETE FROM users WHERE id = $1", user_id
                )

                await create_item(
                    connection,
                    user_id=user_id,
                    name="Test item",
                    description="Test description",
                    category=1,
                    images_qty=0,
                )

    with pytest.raises(asyncpg.ForeignKeyViolationError):
        asyncio.run(create_ad())