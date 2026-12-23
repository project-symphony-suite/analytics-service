"""Run independently from the HTTP service with python -m analytics_service.worker."""

import asyncio
import os
from contextlib import AsyncExitStack

import httpx
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

from .events import GROUP, TOPICS, Event, Message, Project, deliver
from .stores import ClickHouseEventSink, validate_database_name


async def projection(client: httpx.AsyncClient) -> Project:
    sink = ClickHouseEventSink(client)
    await sink.initialize()

    async def record(event: Event) -> None:
        await sink.record(
            {
                "event_id": str(event.event_id),
                "occurred_at": event.occurred_at,
                "event_type": event.event_type,
                "attributes": event.payload.model_dump(
                    mode="json", exclude={"customer_user_id"}, exclude_none=True
                ),
            }
        )

    return record


def client_for_store() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url=os.environ["CLICKHOUSE_URL"],
        auth=(os.getenv("CLICKHOUSE_USER", "symphony"), os.environ["CLICKHOUSE_PASSWORD"]),
        params={"database": validate_database_name(os.getenv("CLICKHOUSE_DATABASE", "symphony"))},
        timeout=4,
    )


async def consume(
    project: Project, servers: str, prefix: str = "", limit: int | None = None
) -> None:
    consumer = AIOKafkaConsumer(
        *(prefix + t for t in TOPICS),
        bootstrap_servers=servers,
        group_id=prefix + GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        isolation_level="read_committed",
    )
    producer = AIOKafkaProducer(bootstrap_servers=servers, enable_idempotence=True)

    async def publish(key: bytes, value: bytes) -> None:
        await producer.send_and_wait(prefix + GROUP + ".dlq", value, key=key)

    async with AsyncExitStack() as stack:
        stack.push_async_callback(producer.stop)
        stack.push_async_callback(consumer.stop)
        async with asyncio.timeout(30):
            await producer.start()
            await consumer.start()
        processed = 0
        while limit is None or processed < limit:
            record = await consumer.getone()
            message = Message(
                record.topic.removeprefix(prefix),
                record.partition,
                record.offset,
                record.key,
                record.value,
            )
            await deliver(message, project, publish)
            async with asyncio.timeout(10):
                await consumer.commit(
                    {TopicPartition(record.topic, record.partition): record.offset + 1}
                )
            processed += 1


async def main() -> None:
    async with client_for_store() as client:
        await consume(await projection(client), os.environ["KAFKA_BOOTSTRAP_SERVERS"])


if __name__ == "__main__":
    asyncio.run(main())
