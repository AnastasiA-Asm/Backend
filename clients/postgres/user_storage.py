import asyncpg


class UserPostgresStorage:
    @staticmethod
    async def create_user(
        connection: asyncpg.Connection,
        *,
        first_name: str,
        last_name: str,
        is_verified: bool,
        violations_qty: int,
    ) -> int:
        return await connection.fetchval(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING id
            """,
            first_name,
            last_name,
            is_verified,
            violations_qty,
        )
