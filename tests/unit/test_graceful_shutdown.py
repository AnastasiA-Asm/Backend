import asyncio
import signal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from aiokafka.structs import TopicPartition

from workers import moderation_worker as worker


@pytest.mark.parametrize(
    "shutdown_signal",
    [signal.SIGINT, signal.SIGTERM],
)
def test_graceful_shutdown(monkeypatch, shutdown_signal):
    consumer = AsyncMock()
    producer = AsyncMock()

    handlers = {}
    actions = []

    partition = TopicPartition(worker.TOPIC, 0)

    message = SimpleNamespace(
        topic=worker.TOPIC,
        partition=0,
        offset=5,
    )

    # сохраняем обработчики сигналов
    def register_signal(sig, handler):
        handlers[sig] = handler

    async def handle_message(message, producer):
        actions.append("started")

        # имитируем остановку во время обработки
        handlers[shutdown_signal](shutdown_signal, None)
        await asyncio.sleep(0)

        actions.append("finished")

    async def commit(offsets):
        actions.append("commit")
        assert offsets == {partition: 6}

    async def stop_consumer():
        actions.append("consumer stopped")

    async def stop_producer():
        actions.append("producer stopped")

    consumer.getmany.side_effect = [
        {partition: [message]},
    ]

    consumer.commit.side_effect = commit
    consumer.stop.side_effect = stop_consumer
    producer.stop.side_effect = stop_producer

    monkeypatch.setattr(
        worker,
        "create_consumer",
        Mock(return_value=consumer),
    )
    monkeypatch.setattr(
        worker,
        "create_producer",
        Mock(return_value=producer),
    )
    monkeypatch.setattr(
        worker,
        "handle_message",
        handle_message,
    )

    async def run():
        monkeypatch.setattr(
            worker.signal,
            "signal",
            register_signal,
        )

        await asyncio.wait_for(
            worker.run_worker(),
            timeout=3,
        )

    asyncio.run(run())

    assert actions == [
        "started",
        "finished",
        "commit",
        "consumer stopped",
        "producer stopped",
    ]

    consumer.getmany.assert_awaited_once()
    consumer.commit.assert_awaited_once()
    consumer.stop.assert_awaited_once()
    producer.stop.assert_awaited_once()


def test_shutdown_while_waiting(monkeypatch):
    consumer = AsyncMock()
    producer = AsyncMock()

    handle_message = AsyncMock()

    monkeypatch.setattr(
        worker,
        "handle_message",
        handle_message,
    )

    async def run():
        stop_event = asyncio.Event()

        async def getmany(**kwargs):
            # сигнал пришел во время ожидания сообщения
            stop_event.set()

            return {
                TopicPartition(worker.TOPIC, 0): [
                    SimpleNamespace(
                        topic=worker.TOPIC,
                        partition=0,
                        offset=5,
                    )
                ]
            }

        consumer.getmany.side_effect = getmany

        await asyncio.wait_for(
            worker.consume_messages(
                consumer,
                producer,
                stop_event,
            ),
            timeout=3,
        )

    asyncio.run(run())

    handle_message.assert_not_awaited()
    consumer.commit.assert_not_awaited()
