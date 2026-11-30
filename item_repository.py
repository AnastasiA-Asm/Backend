import asyncpg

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