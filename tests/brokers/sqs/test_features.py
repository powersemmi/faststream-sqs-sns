"""SQS and SNS behaviour of the broker, in process through ``TestSqsBroker``."""

import asyncio
from typing import Any
from unittest.mock import MagicMock

import pytest
from faststream import AckPolicy
from faststream._internal.endpoint.subscriber.mixins import ConcurrentMixin
from faststream.exceptions import FeatureNotSupportedException, SetupError

from faststream_sqs_sns import (
    CapoSqsBroker,
    FilterPolicy,
    SnsTopic,
    SqsBroker,
    SqsMessage,
    SqsQueue,
    SqsResponse,
)
from faststream_sqs_sns.annotations import SqsBatchMessage
from faststream_sqs_sns.exceptions import SqsServiceError
from faststream_sqs_sns.subscriber.usecase import SqsBatchSubscriber
from faststream_sqs_sns.testing import TestSqsBroker

pytestmark = pytest.mark.asyncio

BOOM = "boom"


def broker() -> CapoSqsBroker:
    return CapoSqsBroker(region="us-east-1")


async def test_sqs_broker_has_no_backend() -> None:
    with pytest.raises(TypeError, match="CapoSqsBroker"):
        SqsBroker()  # type: ignore[abstract]


async def test_topic_reaches_every_subscribed_queue(queue: str) -> None:
    br = broker()
    first, second = MagicMock(), MagicMock()

    @br.subscriber(queue + "-a", topic=queue)
    async def a(m: Any) -> None:
        first(m)

    @br.subscriber(queue + "-b", topic=SnsTopic(queue))
    async def b(m: Any) -> None:
        second(m)

    async with TestSqsBroker(br) as tb:
        await tb.publish("hi", SnsTopic(queue))

    first.assert_called_once_with("hi")
    second.assert_called_once_with("hi")


async def test_consumers_of_one_queue_share_messages(queue: str) -> None:
    br = broker()
    calls: list[str] = []

    @br.subscriber(queue)
    async def a(m: Any) -> None:
        calls.append("a")

    @br.subscriber(queue)
    async def b(m: Any) -> None:
        calls.append("b")

    async with TestSqsBroker(br) as tb:
        for _ in range(4):
            await tb.publish("x", queue)

    assert sorted(calls) == ["a", "a", "b", "b"]


async def test_message_fields(queue: str) -> None:
    br = broker()
    seen: dict[str, Any] = {}

    @br.subscriber(queue + ".fifo")
    async def h(body: str, msg: SqsMessage) -> None:
        seen.update(
            body=body,
            count=msg.receive_count,
            group=msg.message_group_id,
            queue=msg.queue,
            headers=msg.headers,
            correlation_id=msg.correlation_id,
        )

    async with TestSqsBroker(br) as tb:
        await tb.publish(
            "hi",
            queue + ".fifo",
            headers={"n": 1, "f": 1.5, "b": b"\x00"},
            message_group_id="g",
            deduplication_id="d",
            correlation_id="c-1",
        )

    assert seen["body"] == "hi"
    assert seen["count"] == 1
    assert seen["group"] == "g"
    assert seen["queue"] == queue + ".fifo"
    assert seen["correlation_id"] == "c-1"
    assert seen["headers"]["n"] == "1"
    assert seen["headers"]["f"] == "1.5"
    assert seen["headers"]["b"] == b"\x00"


@pytest.mark.parametrize("body", (b"\x00\xff binary", b"", b"\xef\xbf\xbe"))
async def test_non_text_body_round_trips(queue: str, body: bytes) -> None:
    br = broker()
    got: list[Any] = []

    @br.subscriber(queue)
    async def h(msg: SqsMessage) -> None:
        got.append((msg.body, dict(msg.headers)))

    async with TestSqsBroker(br) as tb:
        await tb.publish(body, queue)

    ((received, headers),) = got
    assert received == body
    assert "faststream-encoding" not in headers


async def test_bool_header_is_refused(queue: str) -> None:
    async with TestSqsBroker(broker()) as tb:
        with pytest.raises(TypeError, match="flag"):
            await tb.publish("x", queue, headers={"flag": True})


async def test_fifo_needs_a_group(queue: str) -> None:
    async with TestSqsBroker(broker()) as tb:
        with pytest.raises(SqsServiceError):
            await tb.publish("x", queue + ".fifo", deduplication_id="d")


async def test_fifo_needs_deduplication_unless_by_content(queue: str) -> None:
    br = broker()

    @br.subscriber(
        SqsQueue(queue + ".fifo", attributes={"ContentBasedDeduplication": "true"})
    )
    async def h(m: Any) -> None: ...

    async with TestSqsBroker(br) as tb:
        await tb.publish("x", queue + ".fifo", message_group_id="g")
        with pytest.raises(SqsServiceError):
            await tb.publish("x", queue + "-other.fifo", message_group_id="g")


async def test_delay(queue: str) -> None:
    async with TestSqsBroker(broker()) as tb:
        await tb.publish("x", queue, delay=5)
        with pytest.raises(SqsServiceError):
            await tb.publish(
                "x", queue + ".fifo", message_group_id="g", deduplication_id="d", delay=5
            )
        with pytest.raises(SetupError):
            await tb.publish("x", SnsTopic(queue), delay=5)


async def test_fifo_topic_refuses_a_standard_queue(queue: str) -> None:
    br = broker()

    @br.subscriber(queue, topic=queue + ".fifo")
    async def h(m: Any) -> None: ...

    async with TestSqsBroker(br) as tb:
        with pytest.raises(SqsServiceError):
            await tb.publish(
                "x",
                SnsTopic(queue + ".fifo"),
                message_group_id="g",
                deduplication_id="d",
            )


async def test_publish_batch_in_chunks(queue: str) -> None:
    br = broker()
    got: list[int] = []

    @br.subscriber(queue)
    async def h(m: int) -> None:
        got.append(m)

    async with TestSqsBroker(br) as tb:
        ids = await tb.publish_batch(*range(25), destination=queue)

    assert len(set(ids)) == 25
    assert sorted(got) == list(range(25))


async def test_too_many_attributes_are_refused(queue: str) -> None:
    async with TestSqsBroker(broker()) as tb:
        with pytest.raises(SqsServiceError):
            await tb.publish("x", queue, headers={f"h{i}": "v" for i in range(10)})


async def test_request_is_not_supported(queue: str) -> None:
    async with TestSqsBroker(broker()) as tb:
        with pytest.raises(FeatureNotSupportedException):
            await tb.request("x", queue)


async def test_reply_goes_to_reply_to(queue: str) -> None:
    br = broker()
    replies: list[Any] = []

    @br.subscriber(queue)
    async def h(m: str) -> SqsResponse:
        return SqsResponse(f"re: {m}", headers={"k": "v"})

    @br.subscriber(queue + "-replies")
    async def r(m: str, msg: SqsMessage) -> None:
        replies.append((m, msg.correlation_id, msg.headers["k"]))

    async with TestSqsBroker(br) as tb:
        await tb.publish("hi", queue, reply_to=queue + "-replies", correlation_id="c")

    assert replies == [("re: hi", "c", "v")]


async def test_publisher_decorator_sends_the_result(queue: str) -> None:
    br = broker()
    out: list[Any] = []
    publisher = br.publisher(SnsTopic(queue + "-out"))

    @br.subscriber(queue)
    @publisher
    async def h(m: str) -> str:
        return m.upper()

    @br.subscriber(queue + "-q", topic=queue + "-out")
    async def sink(m: str) -> None:
        out.append(m)

    async with TestSqsBroker(br) as tb:
        await tb.publish("hi", queue)

    assert out == ["HI"]


async def test_get_one_reads_what_was_published(queue: str) -> None:
    br = broker()
    sub = br.subscriber(queue)

    async with TestSqsBroker(br) as tb:
        await tb.start()
        await sub.start()
        await tb.publish("hello", queue)
        msg = await sub.get_one(timeout=1)
        assert msg is not None
        assert await msg.decode() == "hello"
        await msg.ack()
        assert await sub.get_one(timeout=0.2) is None
        await sub.stop()


async def test_iteration(queue: str) -> None:
    br = broker()
    sub = br.subscriber(queue)

    async with TestSqsBroker(br) as tb:
        await sub.start()
        await tb.publish("one", queue)
        await tb.publish("two", queue)
        got = []
        async for msg in sub:
            got.append(await msg.decode())
            if len(got) == 2:
                break
        await sub.stop()

    assert got == ["one", "two"]


async def test_batch_subscriber(queue: str) -> None:
    br = broker()
    got: list[Any] = []

    @br.subscriber(queue, batch=True)
    async def h(body: list[str], msg: SqsBatchMessage) -> None:
        got.append((body, msg.receive_counts, msg.message_group_ids))

    async with TestSqsBroker(br) as tb:
        await tb.publish("a", queue)
        await tb.publish_batch(*"bcdefghijklm", destination=queue)

    assert got[0] == (["a"], [1], [None])
    # One receive brings back at most 10 messages. A standard queue keeps no order, so only
    # the sizes of the batches are certain, not which comes first.
    assert sorted(len(body) for body, _, _ in got[1:]) == [2, 10]
    assert sorted(m for body, _, _ in got[1:] for m in body) == list("bcdefghijklm")


async def test_fifo_batch_keeps_the_order_across_chunks(queue: str) -> None:
    br = broker()
    got: list[str] = []

    @br.subscriber(
        SqsQueue(queue + ".fifo", attributes={"ContentBasedDeduplication": "true"}),
        batch=True,
    )
    async def h(body: list[str]) -> None:
        got.extend(body)

    messages = [f"m{i:02}" for i in range(25)]
    async with TestSqsBroker(br) as tb:
        await tb.publish_batch(
            *messages, destination=queue + ".fifo", message_group_id="g"
        )

    assert got == messages


async def test_batch_ignores_max_workers(queue: str) -> None:
    # upstream's rule for a batch subscriber: warn, then consume one batch at a time
    br = broker()
    with pytest.warns(RuntimeWarning, match="ignored by a batch subscriber") as w:
        sub = br.subscriber(queue, batch=True, max_workers=4)  # type: ignore[call-overload]
    assert w[0].filename == __file__
    assert isinstance(sub, SqsBatchSubscriber)
    assert not isinstance(sub, ConcurrentMixin)

    got: list[list[str]] = []

    @sub
    async def h(body: list[str]) -> None:
        got.append(body)

    async with TestSqsBroker(br) as tb:
        await tb.publish_batch("a", "b", destination=queue)

    assert got == [["a", "b"]]


async def test_error_nacks_by_default(queue: str) -> None:
    br = broker()
    outcomes: list[Any] = []

    @br.subscriber(queue)
    async def h(msg: SqsMessage) -> None:
        outcomes.append(msg)
        raise ValueError(BOOM)

    @br.subscriber(queue + "-r", ack_policy=AckPolicy.REJECT_ON_ERROR)
    async def r(msg: SqsMessage) -> None:
        outcomes.append(msg)
        raise ValueError(BOOM)

    async with TestSqsBroker(br) as tb:
        with pytest.raises(ValueError, match="boom"):
            await tb.publish("x", queue)
        with pytest.raises(ValueError, match="boom"):
            await tb.publish("x", queue + "-r")

    assert [m.raw_message.outcome for m in outcomes] == ["nack", "reject"]


async def test_topic_by_bare_name_in_process(queue: str) -> None:
    br = broker()
    event = asyncio.Event()

    @br.subscriber(queue, topic=queue + "-t")
    async def h(m: Any) -> None:
        event.set()

    async with TestSqsBroker(br) as tb:
        await tb.publisher(SnsTopic(queue + "-t")).publish("x")

    assert event.is_set()


async def test_filter_policy_routes_a_topic_publish(queue: str) -> None:
    br = broker()
    orders, everything = MagicMock(), MagicMock()

    @br.subscriber(queue + "-orders", topic=queue, filter_policy={"kind": ["order"]})
    async def a(m: Any) -> None:
        orders(m)

    @br.subscriber(queue + "-all", topic=queue)
    async def b(m: Any) -> None:
        everything(m)

    async with TestSqsBroker(br) as tb:
        await tb.publish("o", SnsTopic(queue), headers={"kind": "order"})
        await tb.publish("r", SnsTopic(queue), headers={"kind": "refund"})
        await tb.publish("none", SnsTopic(queue))

    orders.assert_called_once_with("o")
    assert [c.args[0] for c in everything.call_args_list] == ["o", "r", "none"]


async def test_filter_policy_on_the_body(queue: str) -> None:
    br = broker()
    seen = MagicMock()
    policy = FilterPolicy(
        {"order": {"total": [{"numeric": [">", 100]}]}}, scope="MessageBody"
    )

    @br.subscriber(queue + "-q", topic=queue, filter_policy=policy)
    async def h(m: Any) -> None:
        seen(m)

    async with TestSqsBroker(br) as tb:
        await tb.publish({"order": {"total": 50}}, SnsTopic(queue))
        await tb.publish({"order": {"total": 150}}, SnsTopic(queue))
        await tb.publish("not json", SnsTopic(queue))

    seen.assert_called_once_with({"order": {"total": 150}})


async def test_filter_policy_applies_to_topic_deliveries_only(queue: str) -> None:
    br = broker()
    seen = MagicMock()

    @br.subscriber(queue, topic=queue + "-t", filter_policy={"kind": ["order"]})
    async def h(m: Any) -> None:
        seen(m)

    async with TestSqsBroker(br) as tb:
        # a send to the queue itself never passes through the subscription
        await tb.publish("direct", queue)

    seen.assert_called_once_with("direct")


async def test_filter_policy_on_number_headers(queue: str) -> None:
    br = broker()
    seen: list[Any] = []

    @br.subscriber(
        queue + "-q", topic=queue, filter_policy={"n": [{"numeric": [">=", 2]}]}
    )
    async def h(m: Any) -> None:
        seen.append(m)

    async with TestSqsBroker(br) as tb:
        for n in range(4):
            await tb.publish(n, SnsTopic(queue), headers={"n": n})

    assert seen == [2, 3]


async def test_filter_policy_needs_a_topic(queue: str) -> None:
    with pytest.raises(SetupError, match="topic"):
        broker().subscriber(queue, filter_policy={"kind": ["order"]})


async def test_filter_policy_refused_by_sns_is_a_setup_error(queue: str) -> None:
    with pytest.raises(SetupError):
        broker().subscriber(queue, topic=queue, filter_policy={"a": {"b": ["c"]}})


async def test_one_queue_with_two_filter_policies_is_refused(queue: str) -> None:
    br = broker()

    @br.subscriber(queue, topic=queue + "-t", filter_policy={"kind": ["a"]})
    async def a(m: Any) -> None: ...

    @br.subscriber(queue, topic=queue + "-t", filter_policy={"kind": ["b"]})
    async def b(m: Any) -> None: ...

    async with TestSqsBroker(br) as tb:
        # SNS keeps one subscription per queue and topic: one policy
        with pytest.raises(SetupError, match="different filter policies"):
            await tb.publish("x", SnsTopic(queue + "-t"), headers={"kind": "a"})
