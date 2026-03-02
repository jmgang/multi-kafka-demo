from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer

from .config import settings

logger = logging.getLogger(__name__)


_consumer_runtime: dict[Consumer, tuple[asyncio.Event, asyncio.Task]] = {}


async def create_producer() -> Producer:
    return Producer({"bootstrap.servers": settings.bootstrap_servers})


async def close_producer(producer: Producer) -> None:
    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, producer.flush)


async def send_event(producer: Producer, event: dict[str, Any]) -> None:
    payload = json.dumps(event).encode()
    producer.produce(settings.topic, payload)
    producer.poll(0)


async def create_consumer(
    *,
    group_id: str,
    queue: "asyncio.Queue[dict[str, Any]]",
) -> Consumer:
    consumer = Consumer(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([settings.topic])
    stop_event = asyncio.Event()
    poll_task = asyncio.create_task(_poll_consumer(consumer, queue, stop_event))
    _consumer_runtime[consumer] = (stop_event, poll_task)
    return consumer


async def stop_consumer(consumer: Consumer) -> None:
    stop_event: asyncio.Event | None = None
    poll_task: asyncio.Task | None = None
    runtime = _consumer_runtime.pop(consumer, None)
    if runtime is not None:
        stop_event, poll_task = runtime
    if stop_event is not None:
        stop_event.set()
    if poll_task is not None:
        await poll_task
    consumer.close()


async def _poll_consumer(
    consumer: Consumer,
    queue: asyncio.Queue,
    stop_event: asyncio.Event,
) -> None:
    loop = asyncio.get_running_loop()
    while not stop_event.is_set():
        msg = await loop.run_in_executor(None, consumer.poll, 1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            logger.warning("Kafka consumer error: %s", msg.error())
            continue
        try:
            payload = json.loads(msg.value().decode())
        except json.JSONDecodeError as exc:
            logger.warning("Invalid payload: %s", exc)
            continue
        await queue.put(payload)
