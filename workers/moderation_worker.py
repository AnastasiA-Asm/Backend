from __future__ import annotations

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
from prometheus_client import start_http_server

from clients.kafka.client import consumer as create_consumer
from clients.kafka.client import producer as create_producer
from clients.kafka.settings import DLQ_TOPIC, GROUP_ID, TOPIC, WORKER_PORT
from clients.postgres.database import DatabaseUnavailable, connect_db
from clients.postgres.task_storage import MissingTask
from observability import metrics
from observability.tracing import (
    configure_logs,
    from_message,
    kafka_headers,
    trace,
    trace_id,
)
from repositories.item_repository import get_prediction_data
from repositories.task_repository import tasks
from services import moderation_service

logger = logging.getLogger(__name__)

MAX_ATTEMPTS = 3
BASE_DELAY = 1.0
MAX_DELAY = 10.0
JITTER = 0.5


class TemporaryModerationError(Exception):
    pass


class DatabaseRetry(TemporaryModerationError):
    pass


DB_ERRORS = (
    DatabaseUnavailable,
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
    asyncpg.InterfaceError,
    OSError,
    asyncpg.DeadlockDetectedError,
    asyncpg.SerializationError,
)


class PermanentModerationError(Exception):
    pass


def backoff_delay(attempt: int) -> float:
    # увеличиваем задержку между попытками
    delay = min(BASE_DELAY * 2**attempt, MAX_DELAY)

    return delay + random.uniform(0, JITTER)


async def process_event(
    event_id: UUID,
    task_id: int,
    item_id: int,
) -> None:
    try:
        async with connect_db() as connection:
            if await tasks.seen(connection, event_id):
                metrics.messages.labels("duplicate").inc()
                return
            previous = await tasks.failure(connection, task_id)
            if previous is not None:
                # После сбоя доставки в DLQ не запускаем модель для failed повторно.
                raise PermanentModerationError(previous)
            ad = await get_prediction_data(connection, item_id)
        if ad is None:
            raise PermanentModerationError("Объявление не найдено")

        try:
            is_violation = await moderation_service.predict_with_delay(ad)
        except (moderation_service.ModelError, TimeoutError) as error:
            raise TemporaryModerationError(str(error)) from error

        try:
            updated = await tasks.complete(event_id, task_id, item_id, is_violation)
        except MissingTask as exc:
            raise PermanentModerationError(str(exc)) from exc
        if updated is None:
            metrics.messages.labels("duplicate").inc()
            return
        metrics.e2e.observe(max(0, float(updated)))
        metrics.messages.labels("completed").inc()
        logger.info("Задача %s выполнена", task_id)

    except (*DB_ERRORS, TimeoutError) as error:
        raise DatabaseRetry(str(error)) from error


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

        except Exception as error:
            # Незнакомую ошибку тоже повторяем, а затем отправляем в DLQ.
            # Иначе одно сообщение останавливало бы воркер при каждом запуске.
            if not isinstance(error, TemporaryModerationError):
                logger.exception("Непредвиденная ошибка обработки")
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
    except (ValueError, TypeError, RecursionError):
        original_message = {
            "raw_base64": base64.b64encode(message.value or b"").decode("ascii")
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


mark_task_failed = tasks.fail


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

    except (ValueError, KeyError, TypeError, RecursionError) as error:
        permanent_error = PermanentModerationError(f"Некорректное сообщение: {error}")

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

    if isinstance(error, DatabaseRetry):
        raise error
    if error is not None:
        await mark_task_failed(task_id, error)
        await send_to_dlq(
            producer,
            message,
            error,
            attempts,
        )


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
                    try:
                        await handle_message(message, producer)
                        partition = TopicPartition(message.topic, message.partition)
                        await consumer.commit({partition: message.offset + 1})
                    except Exception:
                        logger.exception(
                            "Повторим сообщение после восстановления зависимости"
                        )
                        tp = TopicPartition(message.topic, message.partition)
                        if tp in consumer.assignment():
                            consumer.seek(tp, message.offset)
                        try:
                            await asyncio.wait_for(stop_event.wait(), backoff_delay(2))
                        except TimeoutError:
                            pass
                        continue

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

    consumer = create_consumer(
        TOPIC,
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )

    producer = create_producer()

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
    start_http_server(WORKER_PORT)
    asyncio.run(run_worker())
