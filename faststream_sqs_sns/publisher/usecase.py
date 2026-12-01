from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, Union

from faststream._internal.endpoint.publisher import PublisherUsecase
from faststream.response.publish_type import PublishType
from typing_extensions import override

from faststream_sqs_sns.response import Destination, SqsPublishCommand, destination_name
from faststream_sqs_sns.schemas import SnsTopic

if TYPE_CHECKING:
    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.endpoint.publisher import PublisherSpecification
    from faststream._internal.types import PublisherMiddleware
    from faststream.response.response import PublishCommand

    from faststream_sqs_sns.broker.config import SqsBrokerConfig
    from faststream_sqs_sns.schemas import SqsQueue

    from .config import SqsPublisherConfig


class SqsPublisher(PublisherUsecase):
    """Publisher to an SQS queue or an SNS topic."""

    __slots__ = ("_destination", "headers", "message_group_id")

    _outer_config: "SqsBrokerConfig"

    def __init__(
        self,
        config: "SqsPublisherConfig",
        specification: "PublisherSpecification[Any, Any]",
    ) -> None:
        super().__init__(config, specification)

        self._destination = config.destination
        self.headers = config.headers or {}
        self.message_group_id = config.message_group_id

    @property
    def destination(self) -> Destination:
        """The queue or topic, router prefix included."""
        return self._destination.with_prefix(self._outer_config.prefix)

    @property
    def name(self) -> str:
        """The bare name of the queue or topic, router prefix included."""
        return destination_name(self.destination)

    @property
    def is_topic(self) -> bool:
        """Whether this publisher sends to an SNS topic."""
        return isinstance(self._destination, SnsTopic)

    @override
    async def start(self) -> None:
        await super().start()
        config = self._outer_config
        if not config.connected:
            return
        # Resolved (and declared, when asked) once, so a publish costs one call.
        destination = self.destination
        if isinstance(destination, SnsTopic):
            await config.resolver.topic_arn(destination)
        else:
            await config.resolver.queue_url(destination)

    def _command(
        self,
        messages: "tuple[SendableMessage, ...]",
        destination: "str | SqsQueue | SnsTopic | None",
        headers: dict[str, Any] | None,
        correlation_id: str | None,
        reply_to: str,
        message_group_id: str | None,
        deduplication_id: str | None,
        delay: int,
        timeout: float | None,
        publish_type: PublishType,
    ) -> SqsPublishCommand:
        return SqsPublishCommand(
            *messages,
            destination=destination or self.destination,
            headers=self.headers | (headers or {}),
            correlation_id=correlation_id or self._outer_config.id_generator(),
            reply_to=reply_to,
            message_group_id=(
                self.message_group_id if message_group_id is None else message_group_id
            ),
            deduplication_id=deduplication_id,
            delay=delay,
            timeout=timeout,
            _publish_type=publish_type,
        )

    @override
    async def publish(
        self,
        message: "SendableMessage",
        destination: "str | SqsQueue | SnsTopic | None" = None,
        *,
        headers: dict[str, Any] | None = None,
        correlation_id: str | None = None,
        reply_to: str = "",
        message_group_id: str | None = None,
        deduplication_id: str | None = None,
        delay: int = 0,
        timeout: float | None = None,
    ) -> str:
        """Publish a message.

        Args:
            message: the message body.
            destination: a queue or topic other than this publisher's.
            headers: attributes added to the publisher's own.
            correlation_id: the correlation id; generated when omitted.
            reply_to: the queue (name or URL) or topic ARN a consumer replies to.
            message_group_id: the FIFO message group; the publisher's when omitted.
            deduplication_id: the FIFO deduplication id.
            delay: seconds before the message becomes visible, 0 to 900; standard queues
                only.
            timeout: seconds the call may take.

        Returns:
            The message id the service assigned.
        """
        cmd = self._command(
            (message,),
            destination,
            headers,
            correlation_id,
            reply_to,
            message_group_id,
            deduplication_id,
            delay,
            timeout,
            PublishType.PUBLISH,
        )
        result: str = await self._basic_publish(
            cmd,
            producer=self._outer_config.producer,
            _extra_middlewares=(),
        )
        return result

    async def publish_batch(
        self,
        *messages: "SendableMessage",
        destination: "str | SqsQueue | SnsTopic | None" = None,
        headers: dict[str, Any] | None = None,
        correlation_id: str | None = None,
        reply_to: str = "",
        message_group_id: str | None = None,
        deduplication_id: str | None = None,
        delay: int = 0,
        timeout: float | None = None,
    ) -> list[str]:
        """Publish several messages, 10 per call, the calls concurrently.

        Returns:
            The message ids, in the order of the messages.

        Raises:
            BatchPublishError: some messages were not sent; it lists which.
        """
        cmd = self._command(
            messages,
            destination,
            headers,
            correlation_id,
            reply_to,
            message_group_id,
            deduplication_id,
            delay,
            timeout,
            PublishType.PUBLISH,
        )
        result: list[str] = await self._basic_publish_batch(
            cmd,
            producer=self._outer_config.producer,
            _extra_middlewares=(),
        )
        return result

    @override
    async def _publish(
        self,
        cmd: Union["PublishCommand", "SqsPublishCommand"],
        *,
        _extra_middlewares: Iterable["PublisherMiddleware"],
    ) -> None:
        """Called in subscriber flow only."""
        cmd = SqsPublishCommand.from_cmd(cmd)

        if not cmd.destination:
            cmd.set_target(self.destination)
        cmd.add_headers(self.headers, override=False)
        if cmd.message_group_id is None:
            cmd.message_group_id = self.message_group_id

        await self._basic_publish(
            cmd,
            producer=self._outer_config.producer,
            _extra_middlewares=_extra_middlewares,
        )

    @override
    async def request(
        self,
        message: "SendableMessage",
        destination: "str | SqsQueue | SnsTopic | None" = None,
        *,
        correlation_id: str | None = None,
        timeout: float | None = None,
    ) -> Any:
        """Not available on SQS; raises ``FeatureNotSupportedException``.

        Publish with ``reply_to`` naming a queue your service consumes instead.
        """
        cmd = self._command(
            (message,),
            destination,
            None,
            correlation_id,
            "",
            None,
            None,
            0,
            timeout,
            PublishType.REQUEST,
        )
        return await self._basic_request(cmd, producer=self._outer_config.producer)
