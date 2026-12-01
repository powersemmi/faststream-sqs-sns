"""What only the real service shows: publish, consume, settle and shut down on LocalStack.

Every test runs once per backend. The wire is checked through a raw transport that does not
share a line of code with the broker, so a broker that lies about what it sent or deleted
cannot also lie to the check.
"""

import asyncio
import inspect
import time
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

import pytest
import pytest_asyncio
from faststream import AckPolicy

from faststream_sqs_sns import (
    FlowControl,
    RedrivePolicy,
    SqsBroker,
    SqsMessage,
    SqsQueue,
)
from faststream_sqs_sns._transport import (
    BatchResult,
    OutgoingBatchEntry,
    OutgoingMessage,
    ReceivedMessage,
    SettleEntry,
    Transport,
)
from faststream_sqs_sns.annotations import SqsBatchMessage
from faststream_sqs_sns.encoding import BASE64, ENCODING
from faststream_sqs_sns.exceptions import BatchFailure, BatchPublishError
from tests.conftest import ACCOUNT_ID, REGION
from tests.transport.conftest import live_settings, make_transport

from .basic import make_broker

pytestmark = [pytest.mark.aws, pytest.mark.asyncio]


@asynccontextmanager
async def open_raw(backend: str) -> AsyncGenerator[Transport, None]:
    """A transport of its own, to look at the queues the broker works on."""
    transport = make_transport(backend, live_settings())
    await transport.open()
    try:
        yield transport
    finally:
        await transport.close()


@asynccontextmanager
async def connected(broker: SqsBroker) -> AsyncGenerator[SqsBroker, None]:
    await broker.connect()
    try:
        yield broker
    finally:
        await broker.stop()


@asynccontextmanager
async def running(broker: SqsBroker) -> AsyncGenerator[SqsBroker, None]:
    await broker.start()
    try:
        yield broker
    finally:
        await broker.stop()


async def until(
    check: Callable[[], bool | Awaitable[bool]], *, timeout: float = 10.0
) -> None:
    """Poll a condition; a wait of this kind is bounded and never a bare sleep."""
    deadline = time.monotonic() + timeout
    while True:
        result = check()
        if inspect.isawaitable(result):
            result = await result
        if result:
            return
        if time.monotonic() > deadline:
            msg = "condition not met in time"
            raise AssertionError(msg)
        await asyncio.sleep(0.05)


async def counts(raw: Transport, url: str) -> tuple[int, int]:
    """Messages visible and messages in flight, as the service counts them."""
    a = await raw.get_queue_attributes(
        url,
        ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )
    return (
        int(a["ApproximateNumberOfMessages"]),
        int(a["ApproximateNumberOfMessagesNotVisible"]),
    )


async def until_counts(raw: Transport, url: str, expected: tuple[int, int]) -> None:
    last = (-1, -1)

    async def check() -> bool:
        nonlocal last
        last = await counts(raw, url)
        return last == expected

    try:
        await until(check)
    except AssertionError:
        msg = f"queue counts {last}, expected {expected}"
        raise AssertionError(msg) from None


async def pull(
    raw: Transport, url: str, want: int, *, wait: int = 1, rounds: int = 8
) -> list[ReceivedMessage]:
    """Receive until ``want`` messages arrived; the messages stay in flight."""
    got: list[ReceivedMessage] = []
    for _ in range(rounds):
        got.extend(await raw.receive_message(url, max_messages=10, wait_time=wait))
        if len(got) >= want:
            break
    return got


def arn_of_queue(name: str) -> str:
    return f"arn:aws:sqs:{REGION}:{ACCOUNT_ID}:{name}"


@pytest_asyncio.fixture()
async def raw(backend: str) -> AsyncIterator[Transport]:
    async with open_raw(backend) as transport:
        yield transport


# publish


async def test_publish_by_name_url_and_arn(queue: str, raw: Transport) -> None:
    url = await raw.create_queue(queue, {})
    async with connected(make_broker()) as broker:
        await broker.publish("by-name", queue)
        await broker.publish("by-url", url)
        await broker.publish("by-arn", arn_of_queue(queue))

    # a destination resolved to the wrong queue would leave one of these missing
    bodies = sorted(m.body for m in await pull(raw, url, 3))
    assert bodies == ["by-arn", "by-name", "by-url"]


async def test_non_utf8_body_is_base64_on_the_wire(queue: str, raw: Transport) -> None:
    url = await raw.create_queue(queue, {})
    payload = b"\xff\xfe\x00binary"
    async with connected(make_broker()) as broker:
        await broker.publish(payload, queue)

    (wire,) = await pull(raw, url, 1)
    assert wire.attributes[ENCODING] == (BASE64, "String")
    assert wire.body != payload.decode(errors="replace")
    assert wire.body.isascii()


async def test_binary_and_empty_bodies_round_trip(queue: str) -> None:
    broker = make_broker()
    got: list[bytes] = []

    @broker.subscriber(SqsQueue(queue, declare=True, wait_time=1))
    async def h(msg: SqsMessage) -> None:
        got.append(msg.body)

    payload = b"\x00\xff\xfe binary \x01"
    async with running(broker):
        await broker.publish(payload, queue)
        await broker.publish("", queue)
        await until(lambda: len(got) == 2)

    assert sorted(got) == sorted([payload, b""])


async def test_attribute_types_on_the_wire(queue: str, raw: Transport) -> None:
    url = await raw.create_queue(queue, {})
    async with connected(make_broker()) as broker:
        await broker.publish(
            "x",
            queue,
            headers={"s": "text", "n": 5, "f": 1.5, "b": b"\x00\x01\xff"},
            correlation_id="cid-1",
        )

    (wire,) = await pull(raw, url, 1)
    assert wire.attributes["s"] == ("text", "String")
    assert wire.attributes["n"] == ("5", "Number")
    assert wire.attributes["f"] == ("1.5", "Number")
    assert wire.attributes["b"] == (b"\x00\x01\xff", "Binary")
    assert wire.attributes["correlation_id"] == ("cid-1", "String")


async def test_attributes_reach_the_handler(queue: str) -> None:
    broker = make_broker()
    seen: dict[str, Any] = {}

    @broker.subscriber(SqsQueue(queue, declare=True, wait_time=1))
    async def h(msg: SqsMessage) -> None:
        seen.update(headers=dict(msg.headers), cid=msg.correlation_id)

    async with running(broker):
        await broker.publish(
            "x", queue, headers={"s": "t", "n": 7, "b": b"\x01"}, correlation_id="c-9"
        )
        await until(lambda: bool(seen))

    # Number comes back as text, Binary as bytes
    assert seen["headers"]["s"] == "t"
    assert seen["headers"]["n"] == "7"
    assert seen["headers"]["b"] == b"\x01"
    assert seen["cid"] == "c-9"


async def test_fifo_group_and_deduplication_ids(queue: str, raw: Transport) -> None:
    name = f"{queue}.fifo"
    url = await raw.create_queue(name, {"FifoQueue": "true"})
    async with connected(make_broker()) as broker:
        await broker.publish("a", name, message_group_id="g1", deduplication_id="d1")
        # the same deduplication id inside the window: SQS drops the second send
        await broker.publish(
            "a-again", name, message_group_id="g1", deduplication_id="d1"
        )
        await broker.publish("b", name, message_group_id="g1", deduplication_id="d2")

    messages = await pull(raw, url, 3, rounds=3)
    assert [m.body for m in messages] == ["a", "b"]
    assert {m.group_id for m in messages} == {"g1"}


async def test_delay_on_a_standard_queue(queue: str, raw: Transport) -> None:
    url = await raw.create_queue(queue, {})
    async with connected(make_broker()) as broker:
        await broker.publish("later", queue, delay=3)

    assert await raw.receive_message(url, max_messages=1, wait_time=0) == []
    late = await pull(raw, url, 1, wait=2, rounds=3)
    assert [m.body for m in late] == ["later"]


async def test_publish_batch_of_25_keeps_order(queue: str, raw: Transport) -> None:
    url = await raw.create_queue(queue, {})
    bodies = [f"m{i}" for i in range(25)]
    async with connected(make_broker()) as broker:
        ids = await broker.publish_batch(*bodies, destination=queue)

    assert len(ids) == 25
    assert len(set(ids)) == 25
    received = await pull(raw, url, 25, rounds=12)
    by_id = {m.message_id: m.body for m in received}
    # the id at index i is the id of the message with body i
    assert [by_id[i] for i in ids] == bodies


async def test_fifo_publish_batch_keeps_the_group_order(
    queue: str, raw: Transport
) -> None:
    # More than one SendMessageBatch call: their order is the group's order only when the
    # calls go out one after another.
    name = queue + ".fifo"
    url = await raw.create_queue(
        name, {"FifoQueue": "true", "ContentBasedDeduplication": "true"}
    )
    bodies = [f"m{i:02}" for i in range(25)]
    async with connected(make_broker()) as broker:
        await broker.publish_batch(*bodies, destination=name, message_group_id="g")

    got: list[str] = []
    for _ in range(12):
        # a FIFO group yields more only once what is in flight is deleted
        received = await raw.receive_message(url, max_messages=10, wait_time=1)
        got.extend(m.body for m in received)
        if received:
            await raw.delete_message_batch(
                url,
                [SettleEntry(str(i), m.receipt_handle) for i, m in enumerate(received)],
            )
        if len(got) >= len(bodies):
            break
    assert got == bodies


async def test_batch_with_failed_entries_raises_with_indexes(
    queue: str, raw: Transport, monkeypatch: pytest.MonkeyPatch
) -> None:
    # LocalStack takes every entry the broker can build (all entries of a call share
    # headers and FIFO fields, and an oversize entry fails the whole call), so the service
    # side refusal is simulated: two entries are held back and reported failed, the rest
    # go to the real service.
    url = await raw.create_queue(queue, {})
    refused = {"3", "14"}
    async with connected(make_broker()) as broker:
        transport = broker.config.transport
        original = transport.send_message_batch

        async def partial(target: str, entries: Any) -> BatchResult:
            sent: list[OutgoingBatchEntry] = [e for e in entries if e.id not in refused]
            real = await original(target, sent) if sent else BatchResult({}, [])
            failed = [
                BatchFailure(e.id, "Injected", "refused")
                for e in entries
                if e.id in refused
            ]
            return BatchResult(real.ok, [*real.failed, *failed])

        monkeypatch.setattr(transport, "send_message_batch", partial)
        with pytest.raises(BatchPublishError) as info:
            await broker.publish_batch(*range(25), destination=queue)

    err = info.value
    assert [f.id for f in err.failures] == ["3", "14"]
    assert [i for i, v in enumerate(err.message_ids) if v is None] == [3, 14]
    received = await pull(raw, url, 23, rounds=12)
    assert len(received) == 23
    sent_ids = {v for v in err.message_ids if v is not None}
    assert {m.message_id for m in received} == sent_ids


# consume


async def test_ack_deletes_the_message(queue: str, raw: Transport) -> None:
    broker = make_broker()
    got: list[str] = []

    @broker.subscriber(SqsQueue(queue, declare=True, wait_time=1))
    async def h(body: str) -> None:
        got.append(body)

    async with running(broker):
        url = broker.subscribers[0].url  # type: ignore[attr-defined]
        await broker.publish("one", queue)
        await until(lambda: got == ["one"])
        # in flight until deleted: an ack that did nothing leaves one message here
        await until_counts(raw, url, (0, 0))


async def test_nack_redelivers_with_a_higher_receive_count(queue: str) -> None:
    broker = make_broker()
    seen: list[int] = []

    @broker.subscriber(SqsQueue(queue, declare=True, wait_time=1))
    async def h(msg: SqsMessage) -> None:
        seen.append(msg.receive_count)
        if msg.receive_count == 1:
            await msg.nack()

    async with running(broker):
        await broker.publish("x", queue)
        await until(lambda: len(seen) == 2)

    assert seen == [1, 2]


async def test_failing_handler_redelivers_then_redrive_moves_to_dlq(
    queue: str, raw: Transport
) -> None:
    broker = make_broker()
    dlq = f"{queue}-dlq"
    calls: list[int] = []

    @broker.subscriber(
        SqsQueue(
            queue,
            declare=True,
            wait_time=1,
            redrive=RedrivePolicy(dlq, max_receive_count=2),
        )
    )
    async def h(msg: SqsMessage) -> None:
        calls.append(msg.receive_count)
        msg_ = "poison"
        raise RuntimeError(msg_)

    async with running(broker):
        await broker.publish("poison", queue)
        dlq_url = await raw.get_queue_url(dlq)
        await until(lambda: len(calls) >= 2)
        await until_counts(raw, dlq_url, (1, 0))

    # NACK_ON_ERROR redelivered it up to the cap and no further
    assert calls == [1, 2]
    (dead,) = await pull(raw, dlq_url, 1)
    assert dead.body == "poison"


async def test_reject_deletes_without_redelivery(queue: str, raw: Transport) -> None:
    broker = make_broker()
    calls: list[int] = []

    @broker.subscriber(SqsQueue(queue, declare=True, wait_time=1))
    async def h(msg: SqsMessage) -> None:
        calls.append(msg.receive_count)
        await msg.reject()

    async with running(broker):
        url = broker.subscribers[0].url  # type: ignore[attr-defined]
        await broker.publish("x", queue)
        await until(lambda: len(calls) == 1)
        await until_counts(raw, url, (0, 0))
        # a redelivery would show within a poll
        await asyncio.sleep(1.5)

    assert calls == [1]


async def test_manual_policy_leaves_an_unsettled_message_in_flight(
    queue: str, raw: Transport
) -> None:
    broker = make_broker()
    got: list[str] = []

    @broker.subscriber(
        SqsQueue(queue, declare=True, wait_time=1), ack_policy=AckPolicy.MANUAL
    )
    async def h(body: str) -> None:
        got.append(body)

    async with running(broker):
        url = broker.subscribers[0].url  # type: ignore[attr-defined]
        await broker.publish("x", queue)
        await until(lambda: got == ["x"])
        await asyncio.sleep(0.5)
        # the control of test_ack_deletes_the_message: without ack the message is not deleted
        assert await counts(raw, url) == (0, 1)


async def test_concurrent_subscriber_runs_handlers_in_parallel(queue: str) -> None:
    broker = make_broker()
    active = 0
    peak = 0
    all_in = asyncio.Event()

    @broker.subscriber(SqsQueue(queue, declare=True, wait_time=1), max_workers=4)
    async def h(body: str) -> None:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        if active == 4:
            all_in.set()
        try:
            # four handlers can pass this only when they run at the same time
            await asyncio.wait_for(all_in.wait(), 10)
        finally:
            active -= 1

    async with running(broker):
        await broker.publish_batch("a", "b", "c", "d", destination=queue)
        await asyncio.wait_for(all_in.wait(), 10)

    assert peak == 4


@pytest.mark.parametrize("workers", (1, 4))
async def test_fifo_keeps_group_order(queue: str, workers: int) -> None:
    name = f"{queue}.fifo"
    broker = make_broker()
    order: dict[str, list[int]] = {}

    @broker.subscriber(SqsQueue(name, declare=True, wait_time=1), max_workers=workers)
    async def h(body: dict[str, Any]) -> None:
        order.setdefault(body["g"], []).append(body["i"])

    async with connected(broker):
        await broker.declare_queue(SqsQueue(name))
        for g in ("a", "b", "c"):
            for i in range(4):
                await broker.publish(
                    {"g": g, "i": i}, name, message_group_id=g, deduplication_id=f"{g}{i}"
                )
        await broker.start()
        await until(lambda: sum(map(len, order.values())) == 12)

    assert order == {g: [0, 1, 2, 3] for g in "abc"}


@pytest.mark.parametrize("workers", (1, 4))
async def test_fifo_nack_returns_the_rest_of_the_run(queue: str, workers: int) -> None:
    name = f"{queue}.fifo"
    broker = make_broker()
    handled: list[tuple[int, int]] = []

    @broker.subscriber(SqsQueue(name, declare=True, wait_time=1), max_workers=workers)
    async def h(body: int, msg: SqsMessage) -> None:
        handled.append((body, msg.receive_count))
        if body == 1 and msg.receive_count == 1:
            await msg.nack()

    async with connected(broker):
        await broker.declare_queue(SqsQueue(name))
        for i in range(4):
            await broker.publish(i, name, message_group_id="g", deduplication_id=str(i))
        await broker.start()
        await until(lambda: len(handled) >= 5)
        await asyncio.sleep(0.5)

    # 2 and 3 were not handled before the redelivery of 1: they came back untouched,
    # so each shows receive count 2 and the group order 1, 2, 3 holds
    assert handled == [(0, 1), (1, 1), (1, 2), (2, 2), (3, 2)]


async def test_batch_subscriber_gets_a_list_and_settles_all(
    queue: str, raw: Transport
) -> None:
    broker = make_broker()
    batches: list[list[str]] = []
    counts_seen: list[list[int]] = []

    @broker.subscriber(SqsQueue(queue, declare=True, wait_time=1), batch=True)
    async def h(body: list[str], msg: SqsBatchMessage) -> None:
        batches.append(body)
        counts_seen.append(msg.receive_counts)

    async with connected(broker):
        url = await broker.declare_queue(queue)
        await broker.publish_batch(*[f"m{i}" for i in range(5)], destination=queue)
        await broker.start()
        await until(lambda: sum(map(len, batches)) == 5)
        await until_counts(raw, url, (0, 0))

    assert sorted(b for batch in batches for b in batch) == [f"m{i}" for i in range(5)]
    assert all(c == 1 for cs in counts_seen for c in cs)


async def test_get_one_and_iteration(queue: str, raw: Transport) -> None:
    broker = make_broker()
    sub = broker.subscriber(SqsQueue(queue, declare=True, wait_time=1))

    async with running(broker):
        url = sub.url
        assert await sub.get_one(timeout=1.5) is None

        await broker.publish("first", queue)
        message = await sub.get_one(timeout=5)
        assert message is not None
        assert await message.decode() == "first"
        await message.ack()
        await until_counts(raw, url, (0, 0))

        await broker.publish("second", queue)
        async for item in sub:
            assert await item.decode() == "second"
            await item.ack()
            break
        await until_counts(raw, url, (0, 0))


# visibility and flow control


@pytest.mark.slow()
@pytest.mark.timeout(45)
async def test_slow_handler_keeps_its_message_invisible(
    queue: str, raw: Transport
) -> None:
    broker = make_broker()
    seen: list[int] = []
    in_handler = asyncio.Event()
    release = asyncio.Event()

    @broker.subscriber(SqsQueue(queue, declare=True, wait_time=1, visibility_timeout=5))
    async def h(msg: SqsMessage) -> None:
        seen.append(msg.receive_count)
        in_handler.set()
        await release.wait()

    async with running(broker):
        url = broker.subscribers[0].url  # type: ignore[attr-defined]
        await broker.publish("slow", queue)
        await asyncio.wait_for(in_handler.wait(), 10)
        # the queue's own timeout is 5 s: past it only the extender keeps the message held
        await asyncio.sleep(8)
        assert await counts(raw, url) == (0, 1)
        assert await raw.receive_message(url, max_messages=1, wait_time=0) == []
        release.set()
        await until_counts(raw, url, (0, 0))

    assert seen == [1]


async def test_max_in_flight_leaves_the_rest_in_the_queue(
    queue: str, raw: Transport
) -> None:
    broker = make_broker()
    handled: list[str] = []
    first_in = asyncio.Event()
    release = asyncio.Event()

    @broker.subscriber(
        SqsQueue(queue, declare=True, wait_time=1),
        flow_control=FlowControl(max_in_flight=1),
    )
    async def h(body: str) -> None:
        handled.append(body)
        first_in.set()
        await release.wait()

    async with connected(broker):
        url = await broker.declare_queue(queue)
        await broker.publish_batch("a", "b", destination=queue)
        await broker.start()
        await asyncio.wait_for(first_in.wait(), 10)
        await asyncio.sleep(1.5)
        # one held by the handler, one never taken: without the cap both are in flight
        assert await counts(raw, url) == (1, 1)
        release.set()
        await until(lambda: len(handled) == 2)
        await until_counts(raw, url, (0, 0))


# shutdown


async def test_message_received_while_stopping_is_returned_at_once(
    queue: str, raw: Transport
) -> None:
    broker = make_broker()
    calls: list[str] = []

    # the queue's own visibility is 60 s: a message that waited for it would be too late
    @broker.subscriber(SqsQueue(queue, declare=True, wait_time=5, visibility_timeout=60))
    async def h(body: str) -> None:
        calls.append(body)

    await broker.start()
    url = broker.subscribers[0].url  # type: ignore[attr-defined]
    await asyncio.sleep(0.5)  # the long poll is in flight
    stopping = asyncio.create_task(broker.stop())
    await asyncio.sleep(0.2)
    await raw.send_message(url, OutgoingMessage("late", {}))
    await asyncio.wait_for(stopping, 10)

    await until_counts(raw, url, (1, 0))
    assert calls == []
    (back,) = await pull(raw, url, 1)
    assert back.body == "late"
    assert back.receive_count == 2


async def test_stop_with_a_long_poll_in_flight_ends_within_the_graceful_timeout(
    queue: str,
) -> None:
    broker = make_broker(graceful_timeout=2.0)

    @broker.subscriber(SqsQueue(queue, declare=True, wait_time=20))
    async def h(body: str) -> None:
        pass

    await broker.start()
    await asyncio.sleep(0.5)
    started = time.monotonic()
    await broker.stop()
    elapsed = time.monotonic() - started

    # an empty 20 s poll that stop waited out would take far longer
    assert elapsed < 6
