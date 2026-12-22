import asyncpg

from models.schemas import PredictRequest


class ItemPostgresStorage:
    @staticmethod
    async def get_prediction_data(
        connection: asyncpg.Connection,
        item_id: int,
    ) -> PredictRequest | None:
        row = await connection.fetchrow(
            """
            SELECT
                users.id AS seller_id,
                users.is_verified AS is_verified_seller,
                advertisements.id AS item_id,
                advertisements.name,
                advertisements.description,
                advertisements.category,
                advertisements.images_qty
            FROM advertisements
            JOIN users ON users.id = advertisements.user_id
            WHERE advertisements.id = $1
                AND advertisements.is_closed = FALSE
            """,
            item_id,
        )

        if row is None:
            return None

        return PredictRequest(**dict(row))

    @staticmethod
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
            INSERT INTO advertisements (user_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id
            """,
            user_id,
            name,
            description,
            category,
            images_qty,
        )

    @staticmethod
    async def close(connection, item_id):
        closed = await connection.fetchval(
            "UPDATE advertisements SET is_closed = TRUE WHERE id=$1 RETURNING id",
            item_id,
        )
        if closed is None:
            return None
        rows = await connection.fetch(
            "DELETE FROM moderation_results WHERE item_id=$1 RETURNING id", item_id
        )
        return [row["id"] for row in rows]

    @staticmethod
    async def lock_open(connection, item_id):
        return await connection.fetchval(
            "SELECT id FROM advertisements WHERE id=$1 AND NOT is_closed FOR SHARE",
            item_id,
        )
