from typing import TYPE_CHECKING, Any

from faststream.response.publish_type import PublishType
from faststream.response.response import BatchPublishCommand, PublishCommand, Response
from typing_extensions import override

from faststream_sqs_sns.schemas import SnsTopic, SqsQueue, is_topic_arn

if TYPE_CHECKING:
    from faststream._internal.basic_types import SendableMessage

__all__ = ("Destination", "SqsPublishCommand", "SqsResponse", "as_destination")

Destination = SqsQueue | SnsTopic


def as_destination(value: "str | SqsQueue | SnsTopic") -> Destination:
    """A destination from a name, URL or ARN: a topic ARN is a topic, anything else a queue."""
    if isinstance(value, (SqsQueue, SnsTopic)):
        return value
    if is_topic_arn(value):
        return SnsTopic(value)
    return SqsQueue(value)


def destination_name(value: Destination) -> str:
    """The bare name of a queue or topic, for logs, metrics and traces."""
    if isinstance(value, SnsTopic):
        return value.topic_name
    return value.queue_name


class SqsResponse(Response):
    """A handler result with SQS publish options.

    Return it from a handler to set FIFO fields, a delay or attributes on the reply and on
    every publisher the handler is decorated with.
    """

    def __init__(
        self,
        body: "SendableMessage",
        *,
        headers: dict[str, Any] | None = None,
        correlation_id: str | None = None,
        message_group_id: str | None = None,
        deduplication_id: str | None = None,
        delay: int = 0,
    ) -> None:
        super().__init__(body=body, headers=headers, correlation_id=correlation_id)
        self.message_group_id = message_group_id
        self.deduplication_id = deduplication_id
        self.delay = delay

    @override
    def as_publish_command(self) -> "SqsPublishCommand":
        return SqsPublishCommand(
            self.body,
            headers=self.headers,
            correlation_id=self.correlation_id,
            message_group_id=self.message_group_id,
            deduplication_id=self.deduplication_id,
            delay=self.delay,
            _publish_type=PublishType.PUBLISH,
        )


class SqsPublishCommand(BatchPublishCommand):
    """What a publish sends: bodies, the queue or topic, attributes and FIFO fields."""

    def __init__(
        self,
        message: "SendableMessage",
        /,
        *messages: "SendableMessage",
        destination: "str | SqsQueue | SnsTopic | None" = None,
        headers: dict[str, Any] | None = None,
        correlation_id: str | None = None,
        reply_to: str = "",
        message_group_id: str | None = None,
        deduplication_id: str | None = None,
        delay: int = 0,
        timeout: float | None = None,
        _publish_type: PublishType,
    ) -> None:
        target = None if destination is None else as_destination(destination)
        super().__init__(
            message,
            *messages,
            destination="" if target is None else destination_name(target),
            headers=headers,
            correlation_id=correlation_id,
            reply_to=reply_to,
            _publish_type=_publish_type,
        )
        self.target = target
        self.message_group_id = message_group_id
        self.deduplication_id = deduplication_id
        self.delay = delay
        self.timeout = timeout

    def set_target(self, destination: "str | SqsQueue | SnsTopic") -> None:
        """Send to another queue or topic."""
        self.target = as_destination(destination)
        self.destination = destination_name(self.target)

    @classmethod
    def from_cmd(
        cls,
        cmd: "PublishCommand | SqsPublishCommand",
        *,
        batch: bool = False,
    ) -> "SqsPublishCommand":
        if isinstance(cmd, SqsPublishCommand):
            return cmd

        bodies = cmd.batch_bodies if batch else (cmd.body,)
        if not bodies:
            bodies = (None,)
        return cls(
            *bodies,
            destination=cmd.destination or None,
            headers=cmd.headers,
            correlation_id=cmd.correlation_id,
            reply_to=cmd.reply_to,
            message_group_id=getattr(cmd, "message_group_id", None),
            deduplication_id=getattr(cmd, "deduplication_id", None),
            delay=getattr(cmd, "delay", 0),
            timeout=getattr(cmd, "timeout", None),
            _publish_type=cmd.publish_type,
        )

    def __repr__(self) -> str:
        body = [f"body='{self.body}'"]
        if self.extra_bodies:
            body.append(f"extra_bodies={self.extra_bodies}")
        body.append(f"destination='{self.destination}'")
        if self.message_group_id:
            body.append(f"message_group_id='{self.message_group_id}'")
        if self.deduplication_id:
            body.append(f"deduplication_id='{self.deduplication_id}'")
        if self.delay:
            body.append(f"delay={self.delay}")
        if self.reply_to:
            body.append(f"reply_to='{self.reply_to}'")
        body.extend((
            f"headers={self.headers}",
            f"correlation_id='{self.correlation_id}'",
        ))
        return f"{self.__class__.__name__}({', '.join(body)})"
