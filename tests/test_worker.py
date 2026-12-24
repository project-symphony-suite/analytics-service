import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import httpx
import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from analytics_service import worker
from analytics_service.events import GROUP, TOPICS, Message, decode, deliver

BOOKING = str(uuid4())
PAYMENT = str(uuid4())


def sample(
    kind: str = "booking.created", *, saga: bool = False, revision: int | None = None
) -> Message:
    domain = kind.split(".")[0]
    identifier = BOOKING if domain == "booking" else PAYMENT
    payload: dict[str, object] = {"booking_id": BOOKING, "customer_user_id": str(uuid4())}
    if domain == "booking":
        payload.update(
            property_unit_id=str(uuid4()),
            revision=revision if revision is not None else (1 if kind == "booking.created" else 2),
        )
        if saga:
            payload["payment_id"] = PAYMENT
            if kind == "booking.created":
                payload.update(amount_minor=100, currency="USD", expires_at="2030-01-01T10:00:00Z")
    else:
        payload.update(payment_id=PAYMENT, amount_minor=100, currency="USD")
    body = {
        "event_id": str(uuid4()),
        "event_version": 1,
        "event_type": kind,
        "occurred_at": "2026-12-22T00:00:00Z",
        "producer": domain + "-service",
        "aggregate_id": identifier,
        "aggregate_type": domain,
        "correlation_id": BOOKING,
        "payload": payload,
        "extra": True,
    }
    return Message(f"ps.{domain}.v1", 0, 0, identifier.encode(), json.dumps(body).encode())


@pytest.mark.parametrize(
    "kind, revision",
    [
        ("booking.created", 1),
        ("booking.confirmed", 2),
        ("booking.expired", 2),
        ("booking.cancelled", 2),
        ("booking.cancelled", 3),
    ],
)
def test_saga_events(kind: str, revision: int) -> None:
    event = decode(sample(kind, saga=True, revision=revision))
    assert str(event.payload.payment_id) == PAYMENT


@pytest.mark.parametrize(
    "kind,revision",
    [
        ("booking.created", 2),
        ("booking.confirmed", 3),
        ("booking.expired", 1),
        ("booking.cancelled", 4),
    ],
)
def test_wrong_revision(kind: str, revision: int) -> None:
    with pytest.raises(ValueError):
        decode(sample(kind, saga=True, revision=revision))


@pytest.mark.parametrize(
    "field, value",
    [
        ("currency", "usd"),
        ("amount_minor", 0),
        ("amount_minor", 9007199254740992),
        ("expires_at", "2030-02-31T10:00:00Z"),
        ("payment_id", None),
    ],
)
def test_invalid_creation(field: str, value: object) -> None:
    message = sample(saga=True)
    assert message.value
    body = json.loads(message.value)
    body["payload"][field] = value
    with pytest.raises(ValueError):
        decode(Message(message.topic, 0, 0, message.key, json.dumps(body).encode()))
    del body["payload"][field]
    with pytest.raises(ValueError):
        decode(Message(message.topic, 0, 0, message.key, json.dumps(body).encode()))


def test_legacy_boundaries() -> None:
    decode(sample("booking.cancelled"))
    for kind in ("booking.expired", "booking.confirmed"):
        with pytest.raises(ValueError):
            decode(sample(kind))
    with pytest.raises(ValueError):
        decode(sample("booking.cancelled", revision=3))


def test_retries() -> None:
    project = AsyncMock(side_effect=[httpx.ReadTimeout("test"), None])
    publish = AsyncMock()
    asyncio.run(deliver(sample(), project, publish))
    assert project.await_count == 2
    publish.assert_not_awaited()
    project = AsyncMock(side_effect=httpx.ConnectError("test"))
    asyncio.run(deliver(sample(), project, publish))
    assert project.await_count == 3
    publish.assert_awaited_once()
    assert publish.await_args is not None
    assert b"store_unavailable" in publish.await_args.args[1]


def test_invalid_message() -> None:
    with pytest.raises(ValueError):
        decode(sample("booking.unknown"))
    valid = sample()
    with pytest.raises(ValueError):
        decode(Message(valid.topic, 0, 0, b"wrong", valid.value))
    project = AsyncMock()
    publish = AsyncMock()
    asyncio.run(deliver(Message(valid.topic, 0, 0, None, b"malformed"), project, publish))
    project.assert_not_awaited()
    publish.assert_awaited_once()


@pytest.mark.parametrize("failed", [True, False])
def test_dead_letter_commit(failed: bool) -> None:
    consumer = AsyncMock()
    producer = AsyncMock()
    consumer.getone.return_value = SimpleNamespace(
        topic=TOPICS[0], partition=1, offset=12, key=None, value=None
    )
    with (
        patch.object(worker, "AIOKafkaConsumer", return_value=consumer),
        patch.object(worker, "AIOKafkaProducer", return_value=producer),
    ):
        if failed:
            producer.send_and_wait.side_effect = TimeoutError
            with pytest.raises(TimeoutError):
                asyncio.run(worker.consume(AsyncMock(), "fake", limit=1))
            consumer.commit.assert_not_awaited()
        else:
            asyncio.run(worker.consume(AsyncMock(), "fake", limit=1))
            consumer.commit.assert_awaited_once_with({TopicPartition(TOPICS[0], 1): 13})
        producer.send_and_wait.assert_awaited_once()
        consumer.stop.assert_awaited_once()


def test_projection() -> None:
    async def exercise() -> None:
        def handle(request: httpx.Request) -> httpx.Response:
            if request.content.startswith(b"{"):
                assert b"customer_user_id" not in request.content
                assert BOOKING.encode() in request.content
            return httpx.Response(200)

        async with httpx.AsyncClient(
            base_url="http://store", transport=httpx.MockTransport(handle)
        ) as client:
            project = await worker.projection(client)
            await project(decode(sample("payment.authorized")))

    asyncio.run(exercise())


@pytest.mark.integration
def test_kafka() -> None:
    asyncio.run(live())


async def live() -> None:
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    prefix = "test." + uuid4().hex + "."
    topics = [prefix + t for t in (*TOPICS, GROUP + ".dlq")]
    admin = AIOKafkaAdminClient(bootstrap_servers=servers)
    producer = AIOKafkaProducer(bootstrap_servers=servers, enable_idempotence=True)
    reader = AIOKafkaConsumer(
        topics[-1],
        bootstrap_servers=servers,
        group_id=None,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    async with asyncio.timeout(90), worker.client_for_store() as client:
        valid = sample("payment.authorized")
        voided = sample("payment.voided")
        events = [
            valid,
            valid,
            sample(saga=True),
            sample("booking.expired", saga=True),
            voided,
            voided,
        ]
        await admin.start()
        try:
            await admin.create_topics([NewTopic(t, 1, 1) for t in topics])
            await producer.start()
            project = await worker.projection(client)
            for event in events:
                assert event.value and event.key
                await producer.send_and_wait(prefix + event.topic, event.value, key=event.key)
            await producer.send_and_wait(topics[0], b"poison", key=b"bad")
            await worker.consume(project, servers, prefix, limit=len(events) + 1)
            await reader.start()
            dlq = await reader.getone()
            assert dlq.value and json.loads(dlq.value)["reason"] == "invalid_event"
            expected = {str(decode(item).event_id) for item in events}
            event_ids = ",".join(f"'{key}'" for key in expected)
            response = await client.post(
                "/",
                content="SELECT count() FROM domain_events_raw FINAL "
                f"WHERE event_id IN ({event_ids})",
            )
            response.raise_for_status()
            assert int(response.text) == len(expected)
        finally:
            await reader.stop()
            await producer.stop()
            await admin.delete_topics(topics)
            await admin.close()
            ids = ",".join(f"'{decode(item).event_id}'" for item in events)
            cleanup = await client.post(
                "/",
                content=f"ALTER TABLE domain_events_raw DELETE WHERE event_id IN ({ids}) "
                "SETTINGS mutations_sync=1",
            )
            cleanup.raise_for_status()


@pytest.mark.parametrize(
    "status,attempts,reason",
    [
        (422, 1, "store_rejected"),
        (429, 3, "store_unavailable"),
        (503, 3, "store_unavailable"),
    ],
)
def test_projection_retry_policy(status: int, attempts: int, reason: str) -> None:
    request = httpx.Request("POST", "http://store.test")
    response = httpx.Response(status, request=request)
    project = AsyncMock(
        side_effect=httpx.HTTPStatusError("store error", request=request, response=response)
    )
    publish = AsyncMock()
    with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
        asyncio.run(deliver(sample(), project, publish))
        assert sleep.await_count == attempts - 1
    assert project.await_count == attempts
    publish.assert_awaited_once()
    assert publish.await_args is not None
    assert json.loads(publish.await_args.args[1])["reason"] == reason


def test_invalid_payment_event_type() -> None:
    with pytest.raises(ValueError, match="invalid payment type"):
        decode(sample("payment.unknown"))


def test_worker_closes_store_after_broker_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CLICKHOUSE_URL", "http://store.test")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "test")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker.test:9092")
    project = AsyncMock()
    with (
        patch.object(worker, "projection", return_value=project) as setup,
        patch.object(worker, "consume", side_effect=TimeoutError) as consume,
        pytest.raises(TimeoutError),
    ):
        asyncio.run(worker.main())
    consume.assert_awaited_once_with(project, "broker.test:9092")
    assert setup.await_args is not None
    client = setup.await_args.args[0]
    assert isinstance(client, httpx.AsyncClient)
    assert client.base_url.host == "store.test"
    assert client.is_closed


@pytest.mark.parametrize("kind", ["booking.created", "payment.authorized"])
def test_currency_v1(kind: str) -> None:
    fixture = json.loads(Path(__file__).with_name("currency-v1.json").read_text())
    message = sample(kind, saga=True)
    assert message.value
    body = json.loads(message.value)
    for code in fixture["supported"] + fixture["rejected"]:
        body["payload"]["currency"] = code
        record = Message(message.topic, 0, 0, message.key, json.dumps(body).encode())
        if code in fixture["supported"]:
            assert decode(record).payload.currency == code
        else:
            project, publish = AsyncMock(), AsyncMock()
            asyncio.run(deliver(record, project, publish))
            project.assert_not_awaited()
            publish.assert_awaited_once()
            assert publish.await_args is not None
            assert b"invalid_event" in publish.await_args.args[1]
