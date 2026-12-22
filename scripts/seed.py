import asyncio
import json
from pathlib import Path

from clients.postgres.database import connect_db


async def seed():
    async with connect_db() as db:
        async with db.transaction():
            seller = await db.fetchval("""
                INSERT INTO users(first_name,last_name,is_verified,violations_qty)
                VALUES ('Load','Test',false,0) RETURNING id
            """)
            rows = await db.fetch(
                """
                INSERT INTO advertisements(user_id,name,description,category,images_qty)
                SELECT $1, 'Phone', 'Test description', 1, i % 4
                FROM generate_series(1,1000) AS i RETURNING id
            """,
                seller,
            )
    Path("load/ids.json").write_text(json.dumps([r["id"] for r in rows]))
    print("Создано объявлений:", len(rows))


if __name__ == "__main__":
    asyncio.run(seed())
