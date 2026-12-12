import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path

from database import connect_db

LOG_FILE = Path("logs/moderation_monitor.log")
LOCK_FILE = Path("logs/moderation_monitor.lock")

async def get_metrics() -> dict:
    async with connect_db() as connection:
        # задачи, ожидающие модерации
        pending = await connection.fetchrow(
            """
            SELECT
                COUNT(*) AS count,
                COALESCE(
                    EXTRACT(EPOCH FROM NOW() - MIN(created_at)),
                    0
                ) AS oldest
            FROM moderation_results
            WHERE status = 'pending'
            """
        )

        # события, которые еще не отправлены в Kafka
        outbox = await connection.fetchrow(
            """
            SELECT
                COUNT(*) AS count,
                COALESCE(
                    EXTRACT(EPOCH FROM NOW() - MIN(created_at)),
                    0
                ) AS oldest
            FROM outbox
            WHERE published_at IS NULL
            """
        )

        # ошибки за последний час
        failed = await connection.fetchval(
            """
            SELECT COUNT(*)
            FROM moderation_results
            WHERE status = 'failed'
              AND processed_at >= NOW() - INTERVAL '1 hour'
            """
        )

    return {
        "pending_count": pending["count"],
        "oldest_pending_seconds": int(pending["oldest"]),
        "outbox_count": outbox["count"],
        "oldest_outbox_seconds": int(outbox["oldest"]),
        "failed_last_hour": failed,
        "alert": pending["oldest"] > 600,
    }
    
async def run_monitor() -> None:
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    try:
        metrics = await get_metrics()
        record["ok"] = True
        record.update(metrics)

    except Exception as error:
        # если база недоступна, сохраняем ошибку в лог
        record["ok"] = False
        record["error"] = str(error)

    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)

    with LOG_FILE.open("a", encoding="utf-8") as file:
        file.write(json.dumps(record, ensure_ascii=False) + "\n")
        
def main() -> None:
    import fcntl

    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)

    with LOCK_FILE.open("a") as lock_file:
        try:
            # запрещаем одновременный запуск двух экземпляров
            fcntl.flock(
                lock_file,
                fcntl.LOCK_EX | fcntl.LOCK_NB,
            )
        except BlockingIOError:
            return

        asyncio.run(run_monitor())

if __name__ == "__main__":
    main()