import asyncpg
from redis.asyncio import Redis

from redis_storage import get_cache_key
from schemas import PredictRequest

async def get_prediction_data(
    connection: asyncpg.Connection,
    item_id: int,
) -> PredictRequest | None:
    row = await connection.fetchrow(
        """
        SELECT
            users.id AS seller_id,
            users.is_verified AS is_verified_seller,
            items.id AS item_id,
            items.name,
            items.description,
            items.category,
            items.images_qty
        FROM items
        JOIN users ON users.id = items.user_id
        WHERE items.id = $1
            AND items.is_closed = FALSE
        """,
        item_id,
    )

    if row is None:
        return None

    return PredictRequest(**dict(row))

async def create_item(
    connection: asyncpg.Connection,
    *,
    user_id: int,
    name: str,
    description: str,
    category: int,
    images_qty: int,
) -> int:
    return await connection.fetchval(
        """
        INSERT INTO items (user_id, name, description, category, images_qty)
        VALUES ($1, $2, $3, $4, $5)
        RETURNING id
        """,
        user_id,
        name,
        description,
        category,
        images_qty,
    )
    
async def close_item(
    connection: asyncpg.Connection,
    client: Redis,
    item_id: int,
) -> bool:
    async with connection.transaction():
        # закрываем объявление
        closed_item = await connection.fetchval(
            """
            UPDATE items
            SET is_closed = TRUE
            WHERE id = $1
            RETURNING id
            """,
            item_id,
        )

        if closed_item is None:
            return False

        # удаляем результаты и получаем ID задач
        tasks = await connection.fetch(
            """
            DELETE FROM moderation_results
            WHERE item_id = $1
            RETURNING id
            """,
            item_id,
        )

        # удаляем связанные результаты из кэша
        if tasks:
            keys = [
                get_cache_key(task["id"])
                for task in tasks
            ]
            await client.delete(*keys)

    return True