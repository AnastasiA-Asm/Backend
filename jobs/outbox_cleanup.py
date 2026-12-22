import asyncio
import logging

from clients.postgres.database import connect_db
from observability.tracing import configure_logs

logger = logging.getLogger(__name__)

LOCK_ID = 4001


async def cleanup() -> None:
    async with connect_db() as connection:
        # проверяем, не запущена ли уже очистка
        locked = await connection.fetchval(
            "SELECT pg_try_advisory_lock($1)",
            LOCK_ID,
        )

        if not locked:
            logger.info("Очистка уже выполняется")
            return

        try:
            async with connection.transaction():
                # удаляем отправленные события старше суток
                outbox_result = await connection.execute(
                    """
                    DELETE FROM outbox
                    WHERE published_at IS NOT NULL
                      AND published_at < NOW() - INTERVAL '24 hours'
                    """
                )

                # удаляем обработанные события старше 7 дней
                events_result = await connection.execute(
                    """
                    DELETE FROM processed_events
                    WHERE processed_at < NOW() - INTERVAL '7 days'
                    """
                )

            logger.info("Очистка outbox: %s", outbox_result)
            logger.info("Очистка processed_events: %s", events_result)

        finally:
            # освобождаем блокировку даже при ошибке
            await connection.fetchval(
                "SELECT pg_advisory_unlock($1)",
                LOCK_ID,
            )


if __name__ == "__main__":
    configure_logs("cleanup")
    asyncio.run(cleanup())
