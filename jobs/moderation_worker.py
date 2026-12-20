from tracing import configure_logs, trace, kafka_headers, from_message, trace_id
import metrics
from database import DatabaseUnavailable
from prometheus_client import start_http_server
import asyncio
import base64
import json
import logging
import random
import signal
from datetime import datetime, timezone
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.structs import ConsumerRecord, TopicPartition

from redis.exceptions import RedisError

from redis_storage import (
    create_redis_client,
    delete_cached_result,
)

import moderation_service
from database import connect_db
from item_repository import get_prediction_data

logger = logging.getLogger(__name__)

MAX_ATTEMPTS = 3
BASE_DELAY = 1.0
MAX_DELAY = 10.0
JITTER = 0.5

KAFKA_SERVER = "localhost:9092"
TOPIC = "moderation.requests"
DLQ_TOPIC = "moderation.requests.dlq"
GROUP_ID = "moderation-worker"

class TemporaryModerationError(Exception):
    pass

class PermanentModerationError(Exception):
    pass

async def invalidate_cache(task_id: int) -> None:
    try:
        async with create_redis_client() as client:
            await delete_cached_result(client, task_id)

    except RedisError:
        logger.warning(
            "Не удалось удалить кэш задачи %s",
            task_id,
            exc_info=True,
        )

def backoff_delay(attempt: int) -> float:
    # увеличиваем задержку между попытками
    delay = min(BASE_DELAY * 2 ** attempt, MAX_DELAY)

    return delay + random.uniform(0, JITTER)

async def process_event(
    event_id: UUID,
    task_id: int,
    item_id: int,
) -> None:
    try:
        async with connect_db() as connection:
            if await connection.fetchval(
                "SELECT 1 FROM processed_events WHERE event_id=$1", event_id
            ):
                metrics.messages.labels("duplicate").inc()
                return
            ad = await get_prediction_data(connection, item_id)
        if ad is None:
            raise PermanentModerationError("Объявление не найдено")

        is_violation = await moderation_service.predict_with_delay(ad)

        # Повторно проверяем event_id внутри транзакции на случай гонки.
        async with connect_db() as connection:
            async with connection.transaction():
                # проверяем, обрабатывалось ли событие
                inserted = await connection.fetchval(
                    """
                    INSERT INTO processed_events (event_id)
                    VALUES ($1)
                    ON CONFLICT DO NOTHING
                    RETURNING event_id
                    """,
                    event_id,
                )

                if inserted is None:
                    metrics.messages.labels("duplicate").inc()
                    logger.info(
                        "Событие %s уже обработано",
                        event_id,
                    )
                    return

                # сохраняем результат модерации
                updated = await connection.fetchval(
                    """
                    UPDATE moderation_results
                    SET status = 'completed',
                        is_violation = $1,
                        error_message = NULL,
                        processed_at = NOW()
                    WHERE id = $2 AND item_id = $3
                    RETURNING EXTRACT(EPOCH FROM clock_timestamp() - created_at)
                    """,
                    is_violation,
                    task_id,
                    item_id,
                )

                if updated is None:
                    raise PermanentModerationError(
                        "Задача не найдена или не соответствует объявлению"
                    )
        
        metrics.e2e.observe(max(0, float(updated)))
        metrics.messages.labels("completed").inc()
        # удаляем кэш после сохранения результата в БД
        await invalidate_cache(task_id)
        
        logger.info("Задача %s выполнена", task_id)

    except (
        DatabaseUnavailable,
        moderation_service.ModelError,
        asyncpg.PostgresConnectionError,
        asyncpg.CannotConnectNowError,
        asyncpg.TooManyConnectionsError,
        OSError,
        asyncio.TimeoutError,
    ) as error:
        raise TemporaryModerationError(str(error)) from error
    
async def handle_with_retry(
    event_id: UUID,
    task_id: int,
    item_id: int,
) -> tuple[Exception | None, int]:
    for attempt in range(MAX_ATTEMPTS):
        try:
            await process_event(event_id, task_id, item_id)
            return None, attempt + 1

        except PermanentModerationError as error:
            logger.error("Постоянная ошибка: %s", error)
            return error, attempt + 1

        except TemporaryModerationError as error:
            logger.warning(
                "Попытка %s из %s. Ошибка: %s",
                attempt + 1,
                MAX_ATTEMPTS,
                error,
            )

            if attempt == MAX_ATTEMPTS - 1:
                return error, attempt + 1

            metrics.retries.inc()
            delay = backoff_delay(attempt)
            await asyncio.sleep(delay)
            
async def send_to_dlq(
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
    error: Exception,
    attempts: int,
) -> None:
    # сохраняем исходное сообщение
    try:
        original_message = json.loads(message.value)
    except (ValueError, TypeError):
        original_message = {
            "raw_base64": base64.b64encode(
                message.value or b""
            ).decode("ascii")
        }

    # добавляем информацию об ошибке
    payload = {
        "original_message": original_message,
        "error_type": type(error).__name__,
        "error_message": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "topic": message.topic,
        "partition": message.partition,
        "offset": message.offset,
    }

    await producer.send_and_wait(
        DLQ_TOPIC,
        headers=kafka_headers(),
        key=message.key,
        value=json.dumps(
            payload,
            ensure_ascii=False,
        ).encode("utf-8"),
    )

    metrics.dlq.inc()
    metrics.messages.labels("failed").inc()
    logger.warning(
        "Сообщение отправлено в DLQ: %s",
        error,
    )
    
async def mark_task_failed(
    task_id: int,
    error: Exception,
) -> None:
    async with connect_db() as connection:
        await connection.execute(
            """
            UPDATE moderation_results
            SET status = 'failed',
                is_violation = NULL,
                error_message = $1,
                processed_at = NOW()
            WHERE id = $2 AND status = 'pending'
            """,
            str(error),
            task_id,
        )

    # удаляем кэш после изменения статуса задачи
    await invalidate_cache(task_id)
        
async def handle_message(message, producer):
    with trace(trace_id.get() or from_message(message)):
        await process_message(message, producer)


async def process_message(
    message: ConsumerRecord,
    producer: AIOKafkaProducer,
) -> None:
    try:
        # проверяем содержимое сообщения
        data = json.loads(message.value)

        if not isinstance(data, dict):
            raise ValueError("Ожидался JSON-объект")

        event_id = UUID(str(data["event_id"]))
        task_id = data["task_id"]
        item_id = data["item_id"]

        if type(task_id) is not int or not 1 <= task_id <= 2_147_483_647:
            raise ValueError("Некорректный task_id")

        if type(item_id) is not int or not 1 <= item_id <= 2_147_483_647:
            raise ValueError("Некорректный item_id")

        datetime.fromisoformat(data["created_at"])

    except (ValueError, KeyError, TypeError) as error:
        permanent_error = PermanentModerationError(
            f"Некорректное сообщение: {error}"
        )

        await send_to_dlq(
            producer,
            message,
            permanent_error,
            attempts=1,
        )
        return

    # выполняем модерацию с повторными попытками
    error, attempts = await handle_with_retry(
        event_id,
        task_id,
        item_id,
    )

    if error is not None:
        await send_to_dlq(
            producer,
            message,
            error,
            attempts,
        )

        await mark_task_failed(task_id, error)
        
async def consume_messages(
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
    stop_event: asyncio.Event,
) -> None:
    while not stop_event.is_set():
        # получаем одно сообщение из Kafka
        records = await consumer.getmany(
            timeout_ms=1000,
            max_records=1,
        )
        # не начинаем новую обработку после сигнала остановки
        if stop_event.is_set():
            break

        for messages in records.values():
            for message in messages:
                with trace(from_message(message)):
                    await handle_message(message, producer)

                    # подтверждаем обработку сообщения
                    partition = TopicPartition(
                        message.topic,
                        message.partition,
                    )

                    await consumer.commit({
                        partition: message.offset + 1,
                    })

                    logger.info(
                        "Подтвержден offset %s, partition %s",
                        message.offset + 1,
                        message.partition,
                    )
                
async def run_worker():
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    # обрабатываем сигнал остановки
    def request_shutdown(signum, frame):
        loop.call_soon_threadsafe(stop_event.set)

    signal.signal(signal.SIGINT, request_shutdown)
    signal.signal(signal.SIGTERM, request_shutdown)

    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_SERVER,
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )

    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
    )

    try:
        await producer.start()
        await consumer.start()

        logger.info("Воркер запущен")

        await consume_messages(
            consumer,
            producer,
            stop_event,
        )

    finally:
        logger.info("Завершение работы воркера")

        try:
            await consumer.stop()
        finally:
            await producer.stop()

        logger.info("Воркер остановлен")
        
if __name__ == "__main__":
    configure_logs("worker")
    start_http_server(8001)
    asyncio.run(run_worker())