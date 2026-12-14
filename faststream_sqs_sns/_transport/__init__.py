"""The internal protocol the core talks to AWS through.

The core never sees a backend type, a backend exception or a backend dict shape. Each broker
class builds its implementation of ``Transport`` when it connects. Every backend exception is
mapped by class into ``faststream_sqs_sns.exceptions`` before it leaves an adapter.
"""

from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Literal, Protocol

from faststream_sqs_sns.exceptions import BatchFailure

__all__ = (
    "Attribute",
    "AttributeType",
    "AwsCredentials",
    "BatchResult",
    "ConnectionSettings",
    "OutgoingBatchEntry",
    "OutgoingMessage",
    "ReceivedMessage",
    "SendResult",
    "SettleEntry",
    "Transport",
)

AttributeType = Literal["String", "Number", "Binary"]
# One shape for both directions: the value is ``bytes`` only for ``Binary``.
Attribute = tuple[str | bytes, AttributeType]


@dataclass(frozen=True, slots=True)
class AwsCredentials:
    """A static access key pair."""

    access_key_id: str
    secret_access_key: str
    session_token: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class ConnectionSettings:
    """What both backends need to build their clients.

    Attributes:
        region: the AWS region; ``None`` lets the backend resolve it.
        endpoint_url: one endpoint for SQS and SNS; ``None`` uses the AWS endpoints.
        credentials: a static key pair; ``None`` uses the backend's default chain.
        connect_timeout: seconds to open a connection.
        read_timeout: seconds to wait for a response.
        max_connections: connections per host of the SQS client.
    """

    region: str | None = None
    endpoint_url: str | None = None
    credentials: AwsCredentials | None = None
    connect_timeout: float = 5.0
    read_timeout: float = 30.0
    max_connections: int = 10


@dataclass(frozen=True, slots=True)
class OutgoingMessage:
    """One message to send to a queue or publish to a topic.

    ``group_id`` and ``deduplication_id`` are omitted from the request when ``None``; ``delay``
    is omitted when 0.
    """

    body: str
    attributes: Mapping[str, Attribute]
    group_id: str | None = None
    deduplication_id: str | None = None
    delay: int = 0


@dataclass(frozen=True, slots=True)
class OutgoingBatchEntry:
    """One entry of a batch send or publish; ``id`` is unique within the call."""

    id: str
    message: OutgoingMessage


@dataclass(frozen=True, slots=True)
class ReceivedMessage:
    """One message a receive returned."""

    message_id: str
    receipt_handle: str
    body: str
    attributes: Mapping[str, Attribute]
    receive_count: int
    group_id: str | None
    sent_timestamp_ms: int


@dataclass(frozen=True, slots=True)
class SendResult:
    """The service's answer to one send or publish."""

    message_id: str
    sequence_number: str | None = None


@dataclass(frozen=True, slots=True)
class SettleEntry:
    """One entry of a delete (``visibility`` is ``None``) or a visibility change."""

    id: str
    receipt_handle: str
    visibility: int | None = None


@dataclass(frozen=True, slots=True)
class BatchResult:
    """The service's answer to a batch call.

    Attributes:
        ok: entry id to message id; the message id is empty for deletes and visibility
            changes.
        failed: the entries the service did not take.
    """

    ok: Mapping[str, str]
    failed: Sequence[BatchFailure]


class Transport(Protocol):
    """The SQS and SNS calls the core makes.

    Every method raises only ``faststream_sqs_sns.exceptions.SqsError`` subclasses for service
    and network failures. Output keys the service may omit are read as absent, never assumed.
    """

    @property
    def region(self) -> str:
        """The region the clients resolved, known after ``open()``."""
        ...

    @property
    def read_timeout(self) -> float:
        """The read timeout in force on the SQS client, after any user configuration."""
        ...

    async def open(self) -> None:
        """Build and enter the clients."""
        ...

    async def close(self) -> None:
        """Exit the clients; idempotent."""
        ...

    async def get_queue_url(self, name: str, owner_account_id: str | None = None) -> str:
        """GetQueueUrl."""
        ...

    async def get_queue_attributes(
        self, url: str, names: Sequence[str]
    ) -> dict[str, str]:
        """GetQueueAttributes."""
        ...

    async def create_queue(self, name: str, attributes: Mapping[str, str]) -> str:
        """CreateQueue; returns the queue URL."""
        ...

    async def set_queue_attributes(self, url: str, attributes: Mapping[str, str]) -> None:
        """SetQueueAttributes."""
        ...

    async def send_message(self, url: str, message: OutgoingMessage) -> SendResult:
        """SendMessage."""
        ...

    async def send_message_batch(
        self, url: str, entries: Sequence[OutgoingBatchEntry]
    ) -> BatchResult:
        """SendMessageBatch, at most 10 entries."""
        ...

    async def receive_message(
        self,
        url: str,
        *,
        max_messages: int,
        wait_time: int,
        visibility_timeout: int | None = None,
    ) -> list[ReceivedMessage]:
        """ReceiveMessage; an empty poll is ``[]``.

        Asks for every message attribute and the system attributes ApproximateReceiveCount,
        MessageGroupId and SentTimestamp.
        """
        ...

    async def delete_message_batch(
        self, url: str, entries: Sequence[SettleEntry]
    ) -> BatchResult:
        """DeleteMessageBatch, at most 10 entries."""
        ...

    async def change_visibility_batch(
        self, url: str, entries: Sequence[SettleEntry]
    ) -> BatchResult:
        """ChangeMessageVisibilityBatch, at most 10 entries, each with ``visibility`` set."""
        ...

    async def create_topic(self, name: str, attributes: Mapping[str, str]) -> str:
        """CreateTopic; returns the topic ARN."""
        ...

    def list_topic_arns(self) -> AsyncIterator[str]:
        """ListTopics, every page."""
        ...

    async def subscribe_queue(
        self, topic_arn: str, queue_arn: str, attributes: Mapping[str, str]
    ) -> str:
        """Subscribe, protocol ``sqs``; returns the subscription ARN, also of a pending one.

        Empty ``attributes`` are left out of the request: the service then returns an
        existing subscription of the queue whatever its attributes.
        """
        ...

    async def get_subscription_attributes(self, subscription_arn: str) -> dict[str, str]:
        """GetSubscriptionAttributes."""
        ...

    async def set_subscription_attribute(
        self, subscription_arn: str, name: str, value: str
    ) -> None:
        """SetSubscriptionAttributes, one attribute per call as the service takes it."""
        ...

    async def publish(self, topic_arn: str, message: OutgoingMessage) -> SendResult:
        """Publish."""
        ...

    async def publish_batch(
        self, topic_arn: str, entries: Sequence[OutgoingBatchEntry]
    ) -> BatchResult:
        """PublishBatch, at most 10 entries."""
        ...
