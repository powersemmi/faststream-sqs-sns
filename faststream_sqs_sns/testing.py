"""``TestSqsBroker``: the broker in process, with no AWS service behind it."""

import asyncio
import itertools
import time
from collections import defaultdict
from collections.abc import AsyncIterator, Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, cast, overload
from uuid import uuid4

from faststream._internal.testing.broker import TestBroker, change_producer
from faststream.exceptions import SetupError
from typing_extensions import override

from faststream_sqs_sns._filter import matches
from faststream_sqs_sns._transport import (
    BatchResult,
    OutgoingBatchEntry,
    OutgoingMessage,
    ReceivedMessage,
    SendResult,
    SettleEntry,
)
from faststream_sqs_sns.broker.core import SqsBroker
from faststream_sqs_sns.exceptions import SqsServiceError
from faststream_sqs_sns.limits import (
    validate_batch,
    validate_message,
    validate_queue_name,
    validate_topic_name,
)
from faststream_sqs_sns.message import SqsRawMessage
from faststream_sqs_sns.publisher.producer import SqsProducer
from faststream_sqs_sns.publisher.usecase import SqsPublisher
from faststream_sqs_sns.schemas import (
    FilterPolicy,
    SnsTopic,
    SqsQueue,
    partition_for_region,
    topic_arn,
)
from faststream_sqs_sns.subscriber.usecase import SqsBaseSubscriber, SqsBatchSubscriber

if TYPE_CHECKING:
    from faststream_sqs_sns.declare import Resolver
    from faststream_sqs_sns.response import Destination

__all__ = ("TestSqsBroker",)

REGION = "us-east-1"
ACCOUNT_ID = "000000000000"
# A receive of the in-memory queue returns at most this soon when it is empty, so a stopping
# subscriber is never held by a long poll nobody will answer.
MEMORY_WAIT = 0.1


class TestSqsBroker(TestBroker[SqsBroker, Any], broker=SqsBroker):
    """The broker in process: a publish reaches the subscribers of its queue or topic directly.

    It routes the way SQS and SNS do. A queue publish reaches one subscriber of that queue,
    in turn; a topic publish reaches every queue subscribed to the topic (``topic=`` on a
    subscriber) whose filter policy, if any, matches it with SNS semantics; a queue read by ``get_one`` or iteration keeps what is published until it
    is read. A publish AWS refuses (sizes, attribute names and count, FIFO fields, delays)
    raises the same ``SqsServiceError`` with AWS's error code. Settlement is recorded on the
    message; nothing is redelivered.

    Examples:
        >>> async with TestSqsBroker(broker) as br:
        ...     await br.publish({"id": 1}, "orders")
        ...
        ...     handle.mock.assert_called_once_with({"id": 1})
    """

    @overload
    def __init__(
        self: "TestSqsBroker",
        broker: SqsBroker,
        /,
        *,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None: ...

    @overload
    def __init__(
        self: "TestSqsBroker",
        *brokers: SqsBroker,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None: ...

    def __init__(
        self,
        *brokers: SqsBroker,
        with_real: bool = False,
        connect_only: bool | None = None,
    ) -> None:
        super().__init__(*brokers, with_real=with_real, connect_only=connect_only)
        self.service = InMemoryService()

    def create_publisher_fake_subscriber(
        self,
        broker: SqsBroker,
        publisher: Any,
    ) -> tuple["SqsBaseSubscriber", bool]:
        pub = cast("SqsPublisher", publisher)
        destination = pub.destination
        for b in self.brokers:
            for s in b.subscribers:
                sub = cast("SqsBaseSubscriber", s)
                if _reaches(sub, destination):
                    return sub, True

        # Under `with_real` resources are declared only when the publisher declares them: a
        # test never adds resources nobody asked for.
        if isinstance(destination, SnsTopic):
            queue = SqsQueue(
                destination.topic_name,
                declare=destination.declare,
                fifo=destination.fifo,
            )
            fake = broker.subscriber(queue, topic=destination, persistent=False)
        else:
            # the publisher's own declaration: its wait time and attributes hold here too
            fake = broker.subscriber(destination, persistent=False)
        return cast("SqsBaseSubscriber", fake), False

    @contextmanager
    def _patch_producer(self, broker: SqsBroker) -> Generator[None, None, None]:
        producer = InMemoryProducer(broker, self.brokers, self.service)
        with change_producer(broker.config.broker_config, producer):
            yield

    @override
    async def _fake_connect(  # type: ignore[override]
        self,
        broker: SqsBroker,
        *args: Any,
        **kwargs: Any,
    ) -> "InMemoryTransport":
        # Subscribers started after the broker, and `get_one` or iteration, read the
        # in-memory queues through this transport.
        transport = InMemoryTransport(self.service)
        # Every topic exists in process: a bare name resolves without listing topics.
        broker.config.broker_config.connect(transport, account_id=ACCOUNT_ID)
        return transport


def _reaches(sub: SqsBaseSubscriber, destination: "Destination") -> bool:
    if isinstance(destination, SnsTopic):
        topic = sub.topic
        return topic is not None and topic.topic_name == destination.topic_name
    return sub.queue_name == destination.queue_name


class _NoopAcker:
    """Settles a message handed to a handler directly: there is nothing to return."""

    async def ack(self, message: SqsRawMessage) -> None:
        message.outcome = "ack"

    async def nack(self, message: SqsRawMessage) -> None:
        message.outcome = "nack"

    async def reject(self, message: SqsRawMessage) -> None:
        message.outcome = "reject"


_NOOP_ACKER = _NoopAcker()


class InMemoryService:
    """What a queue keeps while no handler reads it."""

    def __init__(self) -> None:
        self.backlog: defaultdict[str, asyncio.Queue[ReceivedMessage]] = defaultdict(
            asyncio.Queue
        )
        self._turn: defaultdict[str, int] = defaultdict(int)
        self._sequence = itertools.count(1)

    def pick(self, queue: str, consumers: Sequence[Any]) -> Any:
        """One consumer of a queue per message, in turn."""
        turn = self._turn[queue]
        self._turn[queue] = turn + 1
        return consumers[turn % len(consumers)]

    def received(self, message: OutgoingMessage, message_id: str) -> ReceivedMessage:
        return ReceivedMessage(
            message_id=message_id,
            receipt_handle=uuid4().hex,
            body=message.body,
            attributes=message.attributes,
            receive_count=1,
            group_id=message.group_id,
            sent_timestamp_ms=int(time.time() * 1000),
        )

    def sequence_number(self) -> str:
        return str(next(self._sequence)).zfill(20)


class InMemoryProducer(SqsProducer):
    """Validates a publish like AWS and delivers it in process."""

    def __init__(
        self,
        broker: SqsBroker,
        brokers: Sequence[SqsBroker],
        service: InMemoryService,
    ) -> None:
        super().__init__(parser=broker._parser, decoder=broker._decoder)
        self.broker = broker
        self.brokers = brokers
        self.service = service
        config = broker.config.broker_config
        self.serializer = config.fd_config._serializer
        if config.broker_codec is not None:
            self.codec = config.broker_codec

    @property
    def subscribers(self) -> Iterable[SqsBaseSubscriber]:
        for b in self.brokers:
            for s in b.subscribers:
                yield cast("SqsBaseSubscriber", s)

    @property
    def publishers(self) -> Iterable[SqsPublisher]:
        for b in self.brokers:
            for p in b.publishers:
                if isinstance(p, SqsPublisher):
                    yield p

    def _declarations(self, destination: "Destination") -> Iterable["Destination"]:
        """Every declaration of the destination the application holds."""
        yield destination
        for sub in self.subscribers:
            if isinstance(destination, SnsTopic):
                if (topic := sub.topic) is not None:
                    yield topic
            else:
                yield sub.queue
        for pub in self.publishers:
            yield pub.destination

    def _content_based_deduplication(self, destination: "Destination") -> bool:
        name = _name(destination)
        return any(
            type(d) is type(destination)
            and _name(d) == name
            and d.content_based_deduplication
            for d in self._declarations(destination)
        )

    def _check(self, destination: "Destination") -> tuple[bool, bool]:
        """Validate the destination's name.

        Returns:
            Whether it is FIFO, and whether it deduplicates by content.
        """
        fifo = bool(destination.fifo)
        if isinstance(destination, SnsTopic):
            if not destination.is_arn:
                validate_topic_name(destination.topic_name, fifo=fifo)
        elif not (destination.is_arn or destination.is_url):
            validate_queue_name(destination.queue_name, fifo=fifo)
        return fifo, self._content_based_deduplication(destination)

    @override
    async def _send_one(
        self, resolver: "Resolver", target: "Destination", message: OutgoingMessage
    ) -> SendResult:
        fifo, dedup = self._check(target)
        topic = isinstance(target, SnsTopic)
        validate_message(
            message, topic=topic, fifo=fifo, content_based_deduplication=dedup
        )
        message_id = uuid4().hex
        await self._deliver(target, (message,), (message_id,))
        return SendResult(message_id, self.service.sequence_number() if fifo else None)

    @override
    async def _send_batch(
        self,
        resolver: "Resolver",
        target: "Destination",
        entries: Sequence[OutgoingBatchEntry],
    ) -> BatchResult:
        fifo, dedup = self._check(target)
        topic = isinstance(target, SnsTopic)
        validate_batch(entries, topic=topic, fifo=fifo, content_based_deduplication=dedup)
        ids = [uuid4().hex for _ in entries]
        await self._deliver(target, [e.message for e in entries], ids)
        return BatchResult({e.id: i for e, i in zip(entries, ids, strict=True)}, [])

    @override
    async def _send_chunks(
        self,
        resolver: "Resolver",
        target: "Destination",
        chunks: Sequence[Sequence[OutgoingBatchEntry]],
    ) -> list[BatchResult]:
        # One chunk after another, whatever the destination: a run of the test is
        # deterministic, and this order is one SQS may produce too.
        return [await self._send_batch(resolver, target, c) for c in chunks]

    async def _deliver(
        self,
        target: "Destination",
        messages: Sequence[OutgoingMessage],
        ids: Sequence[str],
    ) -> None:
        by_queue: dict[str, list[SqsBaseSubscriber]] = defaultdict(list)
        policies: dict[str, FilterPolicy | None] = {}
        if isinstance(target, SnsTopic):
            for sub in self.subscribers:
                if _reaches(sub, target):
                    if target.fifo and not sub.queue.fifo:
                        msg = (
                            f"FIFO topic {target.topic_name!r} cannot deliver to standard "
                            f"queue {sub.queue_name!r}"
                        )
                        raise SqsServiceError(msg, code="InvalidParameter")
                    queue = sub.queue_name
                    if queue in policies and policies[queue] != sub.filter_policy:
                        # SNS keeps one subscription per queue and topic: whichever
                        # subscriber starts last would win on AWS.
                        msg = (
                            f"Subscribers of queue {queue!r} declare different filter "
                            f"policies for topic {target.topic_name!r}"
                        )
                        raise SetupError(msg)
                    policies[queue] = sub.filter_policy
                    by_queue[queue].append(sub)
        else:
            name = target.queue_name
            by_queue[name] = [s for s in self.subscribers if s.queue_name == name]

        for queue, consumers in by_queue.items():
            handlers = [s for s in consumers if s.calls]
            pairs: Iterable[tuple[OutgoingMessage, str]] = zip(messages, ids, strict=True)
            if (policy := policies.get(queue)) is not None:
                pairs = [
                    (m, i)
                    for m, i in pairs
                    if matches(policy.policy, policy.scope, m.body, m.attributes)
                ]
            received = list(itertools.starmap(self.service.received, pairs))
            if not received:
                continue
            if not handlers:
                for r in received:
                    self.service.backlog[queue].put_nowait(r)
                continue
            start = 0
            while start < len(received):
                sub = self.service.pick(queue, handlers)
                # A batch subscriber gets what one receive would bring back together.
                size = (
                    sub.queue.max_messages if isinstance(sub, SqsBatchSubscriber) else 1
                )
                chunk = received[start : start + size]
                start += size
                await sub.process_message(
                    sub._pack([SqsRawMessage(r, queue, "", _NOOP_ACKER) for r in chunk])
                )


def _name(destination: "Destination") -> str:
    if isinstance(destination, SnsTopic):
        return destination.topic_name
    return destination.queue_name


# One method per call of the ``Transport`` protocol: the count is the protocol's.
class InMemoryTransport:  # ruff: ignore[too-many-public-methods]
    """A transport whose queues live in the test process.

    It serves what a subscriber started under the test broker calls: queue resolution, the
    queue's visibility timeout, and receives from the in-memory backlog. Topology is the
    service's concern, not the test's: every queue and topic exists.
    """

    def __init__(self, service: InMemoryService) -> None:
        self._service = service

    @property
    def region(self) -> str:
        return REGION

    @property
    def read_timeout(self) -> float:
        return 60.0

    async def open(self) -> None: ...

    async def close(self) -> None: ...

    @staticmethod
    def _url(name: str) -> str:
        return f"https://sqs.{REGION}.amazonaws.com/{ACCOUNT_ID}/{name}"

    async def get_queue_url(self, name: str, owner_account_id: str | None = None) -> str:
        return self._url(name)

    async def get_queue_attributes(
        self, url: str, names: Sequence[str]
    ) -> dict[str, str]:
        name = url.rsplit("/", 1)[-1]
        partition = partition_for_region(REGION)
        return {
            "VisibilityTimeout": "30",
            "QueueArn": f"arn:{partition}:sqs:{REGION}:{ACCOUNT_ID}:{name}",
        }

    async def create_queue(self, name: str, attributes: Mapping[str, str]) -> str:
        return self._url(name)

    async def set_queue_attributes(
        self, url: str, attributes: Mapping[str, str]
    ) -> None: ...

    async def send_message(self, url: str, message: OutgoingMessage) -> SendResult:
        message_id = uuid4().hex
        self._service.backlog[url.rsplit("/", 1)[-1]].put_nowait(
            self._service.received(message, message_id)
        )
        return SendResult(message_id)

    async def send_message_batch(
        self, url: str, entries: Sequence[OutgoingBatchEntry]
    ) -> BatchResult:
        ok = {}
        for e in entries:
            ok[e.id] = (await self.send_message(url, e.message)).message_id
        return BatchResult(ok, [])

    async def receive_message(
        self,
        url: str,
        *,
        max_messages: int,
        wait_time: int,
        visibility_timeout: int | None = None,
    ) -> list[ReceivedMessage]:
        backlog = self._service.backlog[url.rsplit("/", 1)[-1]]
        try:
            first = await asyncio.wait_for(backlog.get(), min(wait_time, MEMORY_WAIT))
        except asyncio.TimeoutError:
            return []
        received = [first]
        while len(received) < max_messages and not backlog.empty():
            received.append(backlog.get_nowait())
        return received

    async def delete_message_batch(
        self, url: str, entries: Sequence[SettleEntry]
    ) -> BatchResult:
        return BatchResult({e.id: "" for e in entries}, [])

    async def change_visibility_batch(
        self, url: str, entries: Sequence[SettleEntry]
    ) -> BatchResult:
        return BatchResult({e.id: "" for e in entries}, [])

    async def create_topic(self, name: str, attributes: Mapping[str, str]) -> str:
        return topic_arn(REGION, ACCOUNT_ID, name)

    async def list_topic_arns(self) -> AsyncIterator[str]:
        for _ in ():
            yield ""

    async def subscribe_queue(
        self, topic_arn: str, queue_arn: str, attributes: Mapping[str, str]
    ) -> str:
        return f"{topic_arn}:{uuid4()}"

    async def get_subscription_attributes(self, subscription_arn: str) -> dict[str, str]:
        # the subscriber's own filter policy routes topic publishes in process
        return {"RawMessageDelivery": "true"}

    async def set_subscription_attribute(
        self, subscription_arn: str, name: str, value: str
    ) -> None: ...

    async def publish(self, topic_arn: str, message: OutgoingMessage) -> SendResult:
        return SendResult(uuid4().hex)

    async def publish_batch(
        self, topic_arn: str, entries: Sequence[OutgoingBatchEntry]
    ) -> BatchResult:
        return BatchResult({e.id: uuid4().hex for e in entries}, [])
