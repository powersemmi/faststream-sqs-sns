from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Literal, Protocol

from faststream.message import StreamMessage
from typing_extensions import override

if TYPE_CHECKING:
    from faststream_sqs_sns._transport import ReceivedMessage

__all__ = (
    "Acker",
    "Outcome",
    "SqsBatchMessage",
    "SqsBatchRawMessage",
    "SqsMessage",
    "SqsRawMessage",
)

Outcome = Literal["ack", "nack", "reject"]


class Acker(Protocol):
    """Settles the messages of one queue."""

    async def ack(self, message: "SqsRawMessage") -> None: ...

    async def nack(self, message: "SqsRawMessage") -> None: ...

    async def reject(self, message: "SqsRawMessage") -> None: ...


class SqsRawMessage:
    """One received message, the queue it came from and what settles it.

    It wraps the transport's record: reading the body copies nothing.
    """

    __slots__ = ("acker", "outcome", "queue", "received", "url")

    def __init__(
        self,
        received: "ReceivedMessage",
        queue: str,
        url: str,
        acker: Acker,
    ) -> None:
        self.received = received
        self.queue = queue
        self.url = url
        self.acker = acker
        # how the message was settled; a FIFO run stops after a nack
        self.outcome: Outcome | None = None

    @property
    def message_id(self) -> str:
        """The id SQS gave the message."""
        return self.received.message_id

    @property
    def receipt_handle(self) -> str:
        """The handle this receive settles the message by."""
        return self.received.receipt_handle

    @property
    def receive_count(self) -> int:
        """How many times SQS handed the message out, this receive included."""
        return self.received.receive_count

    @property
    def message_group_id(self) -> str | None:
        """The FIFO message group, ``None`` on a standard queue."""
        return self.received.group_id

    @property
    def sent_timestamp(self) -> datetime:
        """When SQS accepted the message."""
        return datetime.fromtimestamp(
            self.received.sent_timestamp_ms / 1000, tz=timezone.utc
        )


@dataclass(slots=True)
class SqsBatchRawMessage:
    """The messages of one receive, handed to a batch handler together."""

    messages: list[SqsRawMessage]
    queue: str


class SqsMessage(StreamMessage[SqsRawMessage]):
    """An SQS message in a handler.

    ``ack`` deletes the message, ``nack`` makes it visible again at once (its receive count
    grows, and the queue's redrive policy counts it), and ``reject`` deletes it too: SQS has
    no reject, and a redrive policy is how a message that keeps failing leaves the queue.
    Each settles once; a later call does nothing.
    """

    @property
    def receive_count(self) -> int:
        """How many times SQS handed the message out, this receive included."""
        return self.raw_message.receive_count

    @property
    def message_group_id(self) -> str | None:
        """The FIFO message group, ``None`` on a standard queue."""
        return self.raw_message.message_group_id

    @property
    def sent_timestamp(self) -> datetime:
        """When SQS accepted the message."""
        return self.raw_message.sent_timestamp

    @property
    def queue(self) -> str:
        """The name of the queue the message came from."""
        return self.raw_message.queue

    @override
    async def ack(self) -> None:
        if self.committed is None:
            await self.raw_message.acker.ack(self.raw_message)
        await super().ack()

    @override
    async def nack(self) -> None:
        if self.committed is None:
            await self.raw_message.acker.nack(self.raw_message)
        await super().nack()

    @override
    async def reject(self) -> None:
        if self.committed is None:
            await self.raw_message.acker.reject(self.raw_message)
        await super().reject()


class SqsBatchMessage(StreamMessage[SqsBatchRawMessage]):
    """The messages of one receive in a batch handler; settling settles every one."""

    @property
    def receive_counts(self) -> list[int]:
        """The receive count of each message."""
        return [m.receive_count for m in self.raw_message.messages]

    @property
    def message_group_ids(self) -> list[str | None]:
        """The FIFO message group of each message."""
        return [m.message_group_id for m in self.raw_message.messages]

    @property
    def queue(self) -> str:
        """The name of the queue the messages came from."""
        return self.raw_message.queue

    @override
    async def ack(self) -> None:
        if self.committed is None:
            for m in self.raw_message.messages:
                await m.acker.ack(m)
        await super().ack()

    @override
    async def nack(self) -> None:
        if self.committed is None:
            for m in self.raw_message.messages:
                await m.acker.nack(m)
        await super().nack()

    @override
    async def reject(self) -> None:
        if self.committed is None:
            for m in self.raw_message.messages:
                await m.acker.reject(m)
        await super().reject()
