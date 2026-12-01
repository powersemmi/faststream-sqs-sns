import asyncio
from collections.abc import Sequence
from typing import Any

import pytest
from faststream.exceptions import FeatureNotSupportedException, IncorrectState, SetupError
from faststream.response.publish_type import PublishType
from faststream.response.response import PublishCommand

from faststream_sqs_sns import SnsTopic, SqsQueue
from faststream_sqs_sns._transport import (
    BatchResult,
    OutgoingBatchEntry,
    OutgoingMessage,
    SendResult,
)
from faststream_sqs_sns.declare import Resolver
from faststream_sqs_sns.exceptions import BatchFailure, BatchPublishError
from faststream_sqs_sns.publisher.producer import FakeSqsProducer, SqsProducer
from faststream_sqs_sns.response import SqsPublishCommand
from faststream_sqs_sns.testing import InMemoryService, InMemoryTransport

pytestmark = pytest.mark.asyncio


class Recording(InMemoryTransport):
    """Records sends and publishes; fails the batch entries whose body is "bad"."""

    def __init__(self) -> None:
        super().__init__(InMemoryService())
        self.calls: list[tuple[str, str, int]] = []
        self.delay = 0.0

    async def send_message(self, url: str, message: OutgoingMessage) -> SendResult:
        await asyncio.sleep(self.delay)
        self.calls.append(("send", url, 1))
        return SendResult("m")

    async def publish(self, topic_arn: str, message: OutgoingMessage) -> SendResult:
        self.calls.append(("publish", topic_arn, 1))
        return SendResult("t")

    def _batch(
        self, kind: str, to: str, entries: Sequence[OutgoingBatchEntry]
    ) -> BatchResult:
        self.calls.append((kind, to, len(entries)))
        ok = {e.id: f"id{e.id}" for e in entries if e.message.body != "bad"}
        failed = [
            BatchFailure(e.id, "InvalidParameterValue", "no")
            for e in entries
            if e.message.body == "bad"
        ]
        return BatchResult(ok, failed)

    async def send_message_batch(
        self, url: str, entries: Sequence[OutgoingBatchEntry]
    ) -> BatchResult:
        return self._batch("send_batch", url, entries)

    async def publish_batch(
        self, topic_arn: str, entries: Sequence[OutgoingBatchEntry]
    ) -> BatchResult:
        return self._batch("publish_batch", topic_arn, entries)


def connected() -> tuple[SqsProducer, Recording]:
    transport = Recording()
    producer = SqsProducer()
    producer.connect(Resolver(transport, account_id="000000000000"), serializer=None)
    return producer, transport


def cmd(*bodies: Any, destination: Any, **kwargs: Any) -> SqsPublishCommand:
    return SqsPublishCommand(
        *bodies, destination=destination, _publish_type=PublishType.PUBLISH, **kwargs
    )


async def test_queue_and_topic() -> None:
    producer, transport = connected()
    assert await producer.publish(cmd("x", destination="orders")) == "m"
    assert await producer.publish(cmd("x", destination=SnsTopic("events"))) == "t"
    assert [c[0] for c in transport.calls] == ["send", "publish"]
    assert transport.calls[1][1] == "arn:aws:sns:us-east-1:000000000000:events"


async def test_batch_chunks_of_ten_and_failures() -> None:
    producer, transport = connected()
    ids = await producer.publish_batch(cmd(*range(23), destination=SnsTopic("events")))
    assert ids == [f"id{i}" for i in range(23)]
    assert [c[2] for c in transport.calls] == [10, 10, 3]

    with pytest.raises(BatchPublishError) as e:
        await producer.publish_batch(cmd("ok", "bad", "ok", destination="orders"))
    assert e.value.message_ids == ["id0", None, "id2"]
    assert [f.id for f in e.value.failures] == ["1"]
    assert "1 of 3" in str(e.value)


async def test_timeout() -> None:
    producer, transport = connected()
    transport.delay = 1
    with pytest.raises(TimeoutError):
        await producer.publish(cmd("x", destination="orders", timeout=0.01))


async def test_renamed_destination_wins() -> None:
    producer, transport = connected()
    command = cmd("x", destination="orders")
    # a middleware may rename the destination string
    command.destination = "other"
    await producer.publish(command)
    assert transport.calls[0][1].endswith("/other")


async def test_errors() -> None:
    producer, _ = connected()
    with pytest.raises(SetupError):
        await producer.publish(cmd("x", destination=None))
    with pytest.raises(SetupError):
        await producer.publish(cmd("x", destination=SnsTopic("t"), delay=3))
    with pytest.raises(FeatureNotSupportedException):
        await producer.request(cmd("x", destination="q"))

    unconnected = FakeSqsProducer()
    assert not unconnected
    with pytest.raises(IncorrectState):
        await unconnected.publish(cmd("x", destination="q"))
    producer.disconnect()
    with pytest.raises(IncorrectState):
        await producer.publish(cmd("x", destination="q"))


async def test_command_from_a_plain_command_and_repr() -> None:
    plain = PublishCommand(
        "x", destination="q", correlation_id="c", _publish_type=PublishType.PUBLISH
    )
    command = SqsPublishCommand.from_cmd(plain)
    assert isinstance(command.target, SqsQueue)
    assert command.destination == "q"
    assert SqsPublishCommand.from_cmd(command) is command

    empty = SqsPublishCommand.from_cmd(
        PublishCommand(None, _publish_type=PublishType.PUBLISH), batch=True
    )
    assert empty.target is None

    full = cmd(
        "a",
        "b",
        destination="q.fifo",
        message_group_id="g",
        deduplication_id="d",
        delay=2,
        reply_to="r",
    )
    text = repr(full)
    for part in (
        "extra_bodies",
        "message_group_id='g'",
        "deduplication_id='d'",
        "delay=2",
    ):
        assert part in text
    assert "reply_to='r'" in text


class Overlap(Recording):
    """Counts the batch calls in flight at once."""

    def __init__(self) -> None:
        super().__init__()
        self.in_flight = 0
        self.peak = 0

    async def send_message_batch(
        self, url: str, entries: Sequence[OutgoingBatchEntry]
    ) -> BatchResult:
        self.in_flight += 1
        self.peak = max(self.peak, self.in_flight)
        await asyncio.sleep(0.01)
        self.in_flight -= 1
        return await super().send_message_batch(url, entries)


@pytest.mark.parametrize(
    ("queue", "peak"),
    (
        # a standard queue keeps no order: the chunks go out together
        ("orders", 3),
        # a FIFO queue keeps the order of the calls: one chunk after another
        ("orders.fifo", 1),
    ),
)
async def test_fifo_chunks_go_out_in_order(queue: str, peak: int) -> None:
    transport = Overlap()
    producer = SqsProducer()
    producer.connect(Resolver(transport, account_id=None), serializer=None)

    await producer.publish_batch(
        cmd(*range(25), destination=queue, message_group_id="g", deduplication_id="d")
    )

    assert transport.peak == peak
    assert [c[2] for c in transport.calls] == [10, 10, 5]
