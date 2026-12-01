import asyncio
from contextlib import AbstractContextManager, nullcontext
from typing import TYPE_CHECKING, Any, Optional

import anyio
from faststream._internal.endpoint.utils import ParserComposition
from faststream._internal.parser import DefaultCodec
from faststream._internal.producer import ProducerProto
from faststream.exceptions import FeatureNotSupportedException, IncorrectState, SetupError
from typing_extensions import override

from faststream_sqs_sns._transport import OutgoingBatchEntry, OutgoingMessage
from faststream_sqs_sns.encoding import build_attributes, encode_body
from faststream_sqs_sns.exceptions import BatchFailure, BatchPublishError
from faststream_sqs_sns.parser import SqsParser
from faststream_sqs_sns.response import Destination, as_destination, destination_name
from faststream_sqs_sns.schemas import SnsTopic

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fast_depends.library.serializer import SerializerProto
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import AsyncCallable, CustomCallable

    from faststream_sqs_sns._transport import BatchResult, SendResult
    from faststream_sqs_sns.declare import Resolver
    from faststream_sqs_sns.response import SqsPublishCommand

__all__ = ("FakeSqsProducer", "SqsProducer")

# Entries per SendMessageBatch and PublishBatch call.
MAX_ENTRIES = 10

REQUEST_NOT_SUPPORTED = (
    "SQS has no reply channel for a request: publish with `reply_to` naming a queue your "
    "service consumes, and consume the reply there."
)


class SqsProducer(ProducerProto["SqsPublishCommand"]):
    """Publishes to queues and topics through the broker's transport."""

    __slots__ = ("_decoder", "_parser", "_resolver", "codec", "serializer")

    _parser: "AsyncCallable"
    _decoder: "AsyncCallable"

    def __init__(
        self,
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
    ) -> None:
        self._resolver: Resolver | None = None
        self.serializer: SerializerProto | None = None
        self.codec: CodecProto = DefaultCodec()

        default = SqsParser()
        self._parser = ParserComposition(parser, default.parse_message)
        self._decoder = ParserComposition(decoder, default.decode_message)

    def connect(
        self,
        resolver: "Resolver",
        *,
        serializer: Optional["SerializerProto"],
        codec: Optional["CodecProto"] = None,
    ) -> None:
        self._resolver = resolver
        self.serializer = serializer
        self.codec = codec or DefaultCodec()

    def disconnect(self) -> None:
        self._resolver = None

    @property
    def resolver(self) -> "Resolver":
        if self._resolver is None:
            msg = "Producer is not connected. Call broker.connect() first."
            raise IncorrectState(msg)
        return self._resolver

    @staticmethod
    def target(cmd: "SqsPublishCommand") -> Destination:
        """Where the command goes; a middleware may have renamed its destination."""
        target = cmd.target
        if target is not None and destination_name(target) == cmd.destination:
            return target
        if not cmd.destination:
            msg = "A publish needs a queue or a topic"
            raise SetupError(msg)
        return as_destination(cmd.destination)

    async def build_messages(
        self, cmd: "SqsPublishCommand", target: Destination
    ) -> list[OutgoingMessage]:
        """One outgoing message per body of the command."""
        if cmd.delay and isinstance(target, SnsTopic):
            msg = "SNS topics take no per-message delay; set DelaySeconds on the queue"
            raise SetupError(msg)
        # a single publish of `None` is one message with an empty body, not an empty batch
        bodies = cmd.batch_bodies if cmd.extra_bodies else (cmd.body,)
        messages = []
        for body in bodies:
            data, content_type = await self.codec.encode(body, self.serializer)
            text, encoding = encode_body(data)
            messages.append(
                OutgoingMessage(
                    text,
                    build_attributes(
                        cmd.headers,
                        correlation_id=cmd.correlation_id,
                        content_type=content_type,
                        reply_to=cmd.reply_to,
                        encoding=encoding,
                    ),
                    cmd.message_group_id,
                    cmd.deduplication_id,
                    cmd.delay,
                )
            )
        return messages

    @override
    async def publish(self, cmd: "SqsPublishCommand") -> str:
        resolver = self.resolver  # a closed broker raises before the encoding work
        target = self.target(cmd)
        (message,) = await self.build_messages(cmd, target)
        with _deadline(cmd.timeout):
            result = await self._send_one(resolver, target, message)
        return result.message_id

    @override
    async def publish_batch(self, cmd: "SqsPublishCommand") -> list[str]:
        resolver = self.resolver
        target = self.target(cmd)
        messages = await self.build_messages(cmd, target)
        entries = [OutgoingBatchEntry(str(i), m) for i, m in enumerate(messages)]
        with _deadline(cmd.timeout):
            results = await self._send_chunks(
                resolver,
                target,
                [
                    entries[start : start + MAX_ENTRIES]
                    for start in range(0, len(entries), MAX_ENTRIES)
                ],
            )
        ids: list[str | None] = [None] * len(entries)
        failures: list[BatchFailure] = []
        for result in results:
            for entry_id, message_id in result.ok.items():
                ids[int(entry_id)] = message_id
            failures.extend(result.failed)
        if failures:
            failures.sort(key=lambda f: int(f.id))
            raise BatchPublishError(ids, failures)
        return [i or "" for i in ids]

    async def _send_chunks(
        self,
        resolver: "Resolver",
        target: Destination,
        chunks: "Sequence[Sequence[OutgoingBatchEntry]]",
    ) -> "list[BatchResult]":
        if target.fifo:
            # A FIFO queue or topic keeps the order of the calls, not of calls in flight
            # together: one chunk goes out after the other, so the batch keeps its order.
            return [await self._send_batch(resolver, target, c) for c in chunks]
        # A standard queue keeps no order: the chunks go out together.
        return list(
            await asyncio.gather(*(self._send_batch(resolver, target, c) for c in chunks))
        )

    async def _send_one(  # ruff: ignore[no-self-use]
        self, resolver: "Resolver", target: Destination, message: OutgoingMessage
    ) -> "SendResult":
        if isinstance(target, SnsTopic):
            arn = await resolver.topic_arn(target)
            return await resolver.transport.publish(arn, message)
        url = await resolver.queue_url(target)
        return await resolver.transport.send_message(url, message)

    async def _send_batch(  # ruff: ignore[no-self-use]
        self,
        resolver: "Resolver",
        target: Destination,
        entries: "Sequence[OutgoingBatchEntry]",
    ) -> "BatchResult":
        if isinstance(target, SnsTopic):
            arn = await resolver.topic_arn(target)
            return await resolver.transport.publish_batch(arn, entries)
        url = await resolver.queue_url(target)
        return await resolver.transport.send_message_batch(url, entries)

    @override
    async def request(self, cmd: "SqsPublishCommand") -> Any:
        raise FeatureNotSupportedException(REQUEST_NOT_SUPPORTED)


def _deadline(timeout: float | None) -> "AbstractContextManager[Any]":
    return nullcontext() if timeout is None else anyio.fail_after(timeout)


class FakeSqsProducer(SqsProducer):
    """The producer of a broker that is not connected: every publish fails loudly."""

    __slots__ = ()

    def __bool__(self) -> bool:
        return False
