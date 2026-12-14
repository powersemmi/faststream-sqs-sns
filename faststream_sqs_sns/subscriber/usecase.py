import asyncio
import logging
import math
import random
import time
from abc import abstractmethod
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import anyio
from faststream._internal.endpoint.subscriber import SubscriberUsecase
from faststream._internal.endpoint.subscriber.mixins import ConcurrentMixin, TasksMixin
from faststream._internal.endpoint.utils import process_msg
from faststream.exceptions import SetupError
from typing_extensions import override

from faststream_sqs_sns.declare import subscribe_queue
from faststream_sqs_sns.exceptions import SqsError
from faststream_sqs_sns.message import SqsBatchRawMessage, SqsRawMessage
from faststream_sqs_sns.parser import SqsBatchParser, SqsParser
from faststream_sqs_sns.publisher.fake import SqsFakePublisher

from .settler import Settler

if TYPE_CHECKING:
    from faststream._internal.endpoint.publisher import PublisherProto
    from faststream._internal.endpoint.subscriber import SubscriberSpecification
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream.message import StreamMessage

    from faststream_sqs_sns._transport import ReceivedMessage, Transport
    from faststream_sqs_sns.broker.config import SqsBrokerConfig
    from faststream_sqs_sns.schemas import SnsTopic, SqsQueue

    from .config import SqsSubscriberConfig

__all__ = (
    "SqsBaseSubscriber",
    "SqsBatchSubscriber",
    "SqsConcurrentSubscriber",
    "SqsDefaultSubscriber",
)

# A response must arrive this long after the long poll ends.
READ_TIMEOUT_MARGIN = 5
# The extender cannot keep a shorter visibility alive.
MIN_VISIBILITY = 5
# Backoff of a retryable poll failure, full jitter between 0 and the cap.
BACKOFF_BASE = 0.1
BACKOFF_MAX = 10.0


class SqsBaseSubscriber(TasksMixin, SubscriberUsecase[Any]):
    """Reads one SQS queue with long polls."""

    __slots__ = (
        "_flow",
        "_max_workers",
        "_polls",
        "_queue",
        "_receiving",
        "_settler",
        "_stopping",
        "_taking",
        "_topic",
        "_url",
        "filter_policy",
    )

    _outer_config: "SqsBrokerConfig"

    def __init__(
        self,
        config: "SqsSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[Any]",
    ) -> None:
        self._set_parser(config)
        super().__init__(config, specification, calls)

        self._queue = config.queue
        self._topic = config.topic
        self.filter_policy = config.filter_policy
        self._flow = config.flow_control
        self._max_workers = config.max_workers
        self._settler: Settler | None = None
        self._url = ""
        self._polls: set[asyncio.Task[None]] = set()
        # polls waiting for a free slot: cancelling them loses nothing
        self._taking: set[asyncio.Task[Any]] = set()
        # polls inside ReceiveMessage
        self._receiving: set[asyncio.Task[Any]] = set()
        self._stopping = False

    @staticmethod
    def _set_parser(config: "SqsSubscriberConfig") -> None:
        parser = SqsParser()
        config.parser = parser.parse_message
        config.decoder = parser.decode_message

    @property
    def queue(self) -> "SqsQueue":
        """The queue, router prefix included."""
        return self._queue.with_prefix(self._outer_config.prefix)

    @property
    def queue_name(self) -> str:
        """The bare queue name, router prefix included."""
        return self.queue.queue_name

    @property
    def topic(self) -> "SnsTopic | None":
        """The topic the queue is subscribed to, router prefix included."""
        if self._topic is None:
            return None
        return self._topic.with_prefix(self._outer_config.prefix)

    @property
    def url(self) -> str:
        """The queue URL, known once the subscriber started."""
        return self._url

    def _make_response_publisher(
        self,
        message: "StreamMessage[Any]",
    ) -> Sequence["PublisherProto"]:
        return (
            SqsFakePublisher(
                producer=self._outer_config.producer,
                reply_to=message.reply_to,
            ),
        )

    @staticmethod
    def build_log_context(
        message: "StreamMessage[Any] | None",
        queue: str = "",
    ) -> dict[str, str]:
        return {
            "queue": queue,
            "message_id": getattr(message, "message_id", ""),
        }

    def get_log_context(
        self,
        message: "StreamMessage[Any] | None",
    ) -> dict[str, str]:
        return self.build_log_context(message=message, queue=self.queue_name)

    def _log_message(self, message: str, level: int) -> None:
        self._outer_config.logger.log(message, level, extra=self.get_log_context(None))

    async def _prepare(self) -> Settler:
        """Resolve (or declare) the queue, subscribe its topic, and build the settler."""
        if self._settler is not None and not self._settler.closed:
            return self._settler

        config = self._outer_config
        transport = config.transport
        queue = self.queue
        if transport.read_timeout < queue.wait_time + READ_TIMEOUT_MARGIN:
            msg = (
                f"read_timeout={transport.read_timeout}s must exceed the wait_time of queue "
                f"{queue.queue_name!r} ({queue.wait_time}s) by {READ_TIMEOUT_MARGIN}s"
            )
            raise SetupError(msg)

        topic = self.topic
        if topic is not None and queue.declare and queue.fifo != topic.fifo:
            # refused before any call, so a wrong pair leaves nothing behind on AWS
            msg = (
                f"Queue {queue.queue_name!r} and topic {topic.topic_name!r} differ in FIFO: "
                "a FIFO topic delivers to FIFO queues only"
            )
            raise SetupError(msg)

        url = await config.resolver.queue_url(queue)
        if topic is not None and queue.declare:
            arn = await config.resolver.topic_arn(topic)
            await subscribe_queue(transport, url, queue, topic, arn, self.filter_policy)

        if queue.visibility_timeout is None:
            attributes = await transport.get_queue_attributes(url, ["VisibilityTimeout"])
            visibility = int(attributes["VisibilityTimeout"])
        else:
            visibility = queue.visibility_timeout
        if visibility < MIN_VISIBILITY:
            msg = (
                f"Queue {queue.queue_name!r} has a visibility timeout of {visibility}s; a "
                f"subscriber needs at least {MIN_VISIBILITY}s to keep a message held"
            )
            raise SetupError(msg)

        flow = self._flow
        cap = flow.max_in_flight or (self._max_workers + flow.polls * queue.max_messages)
        self._url = url
        self._settler = Settler(
            transport,
            url,
            flow=flow,
            visibility=visibility,
            cap=cap,
            log=self._log_message,
        )
        self._settler.start()
        return self._settler

    @override
    async def start(self) -> None:
        await super().start()

        try:
            await self._prepare()
        except Exception as e:
            self._log_message(
                f"Subscriber of queue {self.queue_name!r} failed to start: {e!r}",
                logging.ERROR,
            )
            raise

        self._stopping = False
        if self.calls:
            for _ in range(self._flow.polls):
                task = asyncio.create_task(self._poll_loop())
                self._polls.add(task)
                task.add_done_callback(self._polls.discard)

        self._post_start()

    @override
    async def stop(self) -> None:
        # No new receive from here on. Receives in flight and running handlers are awaited
        # together, under the one graceful timeout upstream gives a subscriber; whatever a
        # receive brings back after this point goes to the queue at once.
        self._stopping = True
        for task in list(self._taking):
            task.cancel()
        self._return_queued()

        # StopConsume stops the subscriber from inside a poll loop: that loop is not awaited.
        pending = self._polls - {asyncio.current_task()}
        not_done, _ = await asyncio.gather(
            self._wait_polls(pending, self._outer_config.graceful_timeout),
            # upstream's handler wait, bounded by the same graceful timeout
            super().stop(),
        )

        receiving = len(not_done & self._receiving)
        for task in not_done:
            task.cancel()
        if not_done:
            await asyncio.wait(not_done)
        if receiving:
            self._log_message(
                f"{receiving} receive(s) on queue {self.queue_name!r} were cancelled at the "
                "graceful timeout: their messages, if any, return after the visibility "
                "timeout",
                logging.WARNING,
            )

        # Pending settlements go out and held messages return before the clients close.
        if self._settler is not None:
            await self._settler.close()
            self._settler = None

    @staticmethod
    async def _wait_polls(
        pending: set["asyncio.Task[None]"], timeout: float | None
    ) -> set["asyncio.Task[None]"]:
        if not pending:
            return set()
        _, not_done = await asyncio.wait(pending, timeout=timeout)
        return not_done

    def _return_queued(self) -> None:
        """Return the messages received and still waiting for a worker."""

    def _wrap(self, received: "ReceivedMessage", settler: Settler) -> SqsRawMessage:
        return SqsRawMessage(received, self.queue_name, self._url, settler)

    async def _receive(
        self, settler: Settler, want: int, wait_time: int
    ) -> list[SqsRawMessage]:
        """Take slots, receive, and hold what came back."""
        task = asyncio.current_task()
        assert task is not None
        self._taking.add(task)
        try:
            n = await settler.slots.take(want)
        finally:
            self._taking.discard(task)

        transport: Transport = self._outer_config.transport
        started = time.monotonic()
        self._receiving.add(task)
        try:
            received = await transport.receive_message(
                self._url,
                max_messages=n,
                wait_time=wait_time,
                visibility_timeout=self.queue.visibility_timeout,
            )
        except BaseException:
            settler.slots.give(n)
            raise
        finally:
            self._receiving.discard(task)

        settler.slots.give(n - len(received))
        messages = []
        for r in received:
            settler.hold(r.receipt_handle, started)
            messages.append(self._wrap(r, settler))
        return messages

    async def _poll_loop(self) -> None:
        try:
            await self._poll()
        except Exception as e:
            # Nothing awaits a poll task: an unexpected error is logged here, not lost.
            self._log_message(
                f"Subscriber of queue {self.queue_name!r} stopped: {e!r}", logging.ERROR
            )

    async def _poll(self) -> None:
        settler = self._settler
        assert settler is not None
        queue = self.queue
        attempt = 0
        while not self._stopping:
            try:
                messages = await self._receive(
                    settler, queue.max_messages, queue.wait_time
                )
            # the poll is retried in this loop, so the handler belongs inside it
            except SqsError as e:
                if self._stopping:
                    return
                if not e.retryable:
                    self._log_message(
                        f"Subscriber of queue {self.queue_name!r} stopped: {e!r}",
                        logging.ERROR,
                    )
                    return
                attempt += 1
                delay = random.uniform(  # ruff: ignore[suspicious-non-cryptographic-random-usage] - jitter, not cryptography
                    0, min(BACKOFF_MAX, BACKOFF_BASE * 2**attempt)
                )
                self._log_message(
                    f"Receive from {self.queue_name!r} failed ({e!r}), retrying in "
                    f"{delay:.1f}s",
                    logging.WARNING,
                )
                await asyncio.sleep(delay)
                continue
            attempt = 0
            if not messages:
                continue
            if self._stopping:
                settler.return_now(m.receipt_handle for m in messages)
                return
            await self._dispatch(messages, settler)

    async def _run(self, messages: Sequence[SqsRawMessage], settler: Settler) -> None:
        """Handle messages in order; on a FIFO queue a nack returns the rest of its group.

        SQS hands out one group's messages in order; returning the rest after a nack keeps
        that order on redelivery. A reject drops its message and the run goes on.
        """
        fifo = bool(self.queue.fifo)
        stopped_groups: set[str | None] = set()
        for i, message in enumerate(messages):
            if self._stopping:
                settler.return_now(m.receipt_handle for m in messages[i:])
                return
            if fifo and message.message_group_id in stopped_groups:
                settler.return_now((message.receipt_handle,))
                continue
            await self.consume(message)
            if fifo and message.outcome == "nack":
                stopped_groups.add(message.message_group_id)

    @abstractmethod
    async def _dispatch(self, messages: list[SqsRawMessage], settler: Settler) -> None:
        raise NotImplementedError

    def _pack(self, messages: list[SqsRawMessage]) -> Any:  # ruff: ignore[no-self-use]
        """What one receive is handed to the parser as."""
        return messages[0]

    @property
    def _get_one_count(self) -> int:
        return 1

    @override
    async def get_one(
        self,
        *,
        timeout: float = 5.0,
    ) -> "StreamMessage[Any] | None":
        assert not self.calls, (
            "You can't use `get_one` method if subscriber has registered handlers."
        )
        settler = await self._prepare()

        messages: list[SqsRawMessage] = []
        deadline = time.monotonic() + timeout
        with anyio.move_on_after(timeout):
            while not messages:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                # The receive is not cancelled at the deadline: SQS would keep what it
                # handed out invisible. It is bounded by its own wait time instead.
                with anyio.CancelScope(shield=True):
                    messages = await self._receive(
                        settler,
                        self._get_one_count,
                        min(math.ceil(remaining), self.queue.wait_time or 1),
                    )

        if not messages:
            return None
        raw_msg = self._pack(messages)
        return await self._parse(raw_msg)

    async def _parse(self, raw_msg: Any) -> "StreamMessage[Any]":
        async_parser, async_decoder = self._get_parser_and_decoder()
        context = self._outer_config.context
        msg: StreamMessage[Any] = await process_msg(  # type: ignore[assignment]
            msg=raw_msg,
            middlewares=(m(raw_msg, context=context) for m in self._broker_middlewares),
            parser=async_parser,
            decoder=async_decoder,
        )
        return msg

    @override
    async def __aiter__(self) -> AsyncIterator["StreamMessage[Any]"]:
        settler = await self._prepare()
        queue = self.queue
        while True:
            messages = await self._receive(settler, self._get_one_count, queue.wait_time)
            if not messages:
                continue
            if self._get_one_count == 1:
                for m in messages:
                    yield await self._parse(m)
            else:
                yield await self._parse(self._pack(messages))


class SqsDefaultSubscriber(SqsBaseSubscriber):
    """Handles one message at a time, in the order of each receive."""

    __slots__ = ()

    async def _dispatch(self, messages: list[SqsRawMessage], settler: Settler) -> None:
        await self._run(messages, settler)


@dataclass(slots=True)
class _Run:
    """Messages of one FIFO group from one receive: one worker handles them in order."""

    messages: list[SqsRawMessage]


class SqsConcurrentSubscriber(ConcurrentMixin[Any], SqsBaseSubscriber):
    """Handles up to ``max_workers`` messages at once.

    On a FIFO queue one worker handles the messages of one group from one receive, in order.
    """

    @override
    async def start(self) -> None:
        await super().start()
        self.start_consume_task()

    async def _dispatch(self, messages: list[SqsRawMessage], settler: Settler) -> None:
        if not self.queue.fifo:
            for m in messages:
                await self._put_msg(m)
            return
        runs: dict[str | None, list[SqsRawMessage]] = {}
        for m in messages:
            runs.setdefault(m.message_group_id, []).append(m)
        for run in runs.values():
            await self._put_msg(_Run(run))

    @override
    async def _consume_msg(self, msg: Any) -> None:
        async with self.limiter:
            if isinstance(msg, _Run):
                settler = self._settler
                if settler is not None:
                    await self._run(msg.messages, settler)
            else:
                await self.consume(msg)

    def _return_queued(self) -> None:
        settler = self._settler
        if settler is None:
            return
        while True:
            try:
                item = self.receive_stream.receive_nowait()
            except (anyio.WouldBlock, anyio.EndOfStream, anyio.ClosedResourceError):
                return
            messages = item.messages if isinstance(item, _Run) else (item,)
            settler.return_now(m.receipt_handle for m in messages)


class SqsBatchSubscriber(SqsBaseSubscriber):
    """Hands the messages of each receive to the handler as one batch."""

    __slots__ = ()

    @staticmethod
    def _set_parser(config: "SqsSubscriberConfig") -> None:
        parser = SqsBatchParser()
        config.parser = parser.parse_batch
        config.decoder = parser.decode_batch

    def _pack(self, messages: list[SqsRawMessage]) -> SqsBatchRawMessage:
        return SqsBatchRawMessage(messages, self.queue_name)

    @property
    def _get_one_count(self) -> int:
        return self.queue.max_messages

    async def _dispatch(self, messages: list[SqsRawMessage], settler: Settler) -> None:
        await self.consume(self._pack(messages))
