import logging
from abc import abstractmethod
from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING, Any, Optional, TypedDict

import anyio
from fast_depends import Provider, dependency_provider
from faststream._internal.broker import BrokerUsecase
from faststream._internal.constants import EMPTY
from faststream._internal.context.repository import ContextRepo
from faststream._internal.di import FastDependsConfig
from faststream._internal.types import IdGenerator
from faststream.message import gen_cor_id
from faststream.middlewares import AckPolicy
from faststream.response.publish_type import PublishType
from faststream.specification.schema import BrokerSpec
from typing_extensions import override

from faststream_sqs_sns._transport import ConnectionSettings, Transport
from faststream_sqs_sns.broker.config import SqsBrokerConfig
from faststream_sqs_sns.declare import declare_queue, declare_topic
from faststream_sqs_sns.exceptions import ServiceUnavailableError, SqsError
from faststream_sqs_sns.publisher.producer import SqsProducer
from faststream_sqs_sns.response import SqsPublishCommand
from faststream_sqs_sns.schemas import SnsTopic, SqsQueue
from faststream_sqs_sns.security import parse_security
from faststream_sqs_sns.subscriber.usecase import SqsBaseSubscriber

from .logging import make_sqs_logger_state
from .registrator import SqsRegistrator

if TYPE_CHECKING:
    from types import TracebackType

    from fast_depends.dependencies import Dependant
    from fast_depends.library.serializer import SerializerProto
    from faststream._internal.basic_types import LoggerProto, SendableMessage
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import BrokerMiddleware, CustomCallable
    from faststream.security import BaseSecurity
    from faststream.specification.schema.extra import Tag, TagDict

__all__ = ("SqsBroker", "SqsBrokerOptions")

# Connections the SQS client keeps beyond one per poll loop: publishes and settlements.
EXTRA_CONNECTIONS = 10
PING_QUEUE = "faststream-ping"


class SqsBrokerOptions(TypedDict, total=False):
    """The arguments every SQS broker class takes; see ``SqsBroker``."""

    region: str | None
    endpoint_url: str | None
    account_id: str | None
    connect_timeout: float
    read_timeout: float
    max_connections: int | None
    graceful_timeout: float | None
    decoder: Optional["CustomCallable"]
    parser: Optional["CustomCallable"]
    codec: Optional["CodecProto"]
    dependencies: Sequence["Dependant"]
    middlewares: Sequence["BrokerMiddleware[Any, Any]"]
    routers: Iterable[SqsRegistrator]
    ack_policy: AckPolicy
    id_generator: IdGenerator
    specification_url: str | None
    protocol: str | None
    protocol_version: str | None
    description: str | None
    tags: Iterable["Tag | TagDict"]
    security: Optional["BaseSecurity"]
    logger: Optional["LoggerProto"]
    log_level: int
    apply_types: bool
    serializer: Optional["SerializerProto"]
    provider: Optional["Provider"]
    context: Optional["ContextRepo"]


class SqsBroker(
    SqsRegistrator,
    BrokerUsecase[Any, Transport, SqsBrokerConfig],
):
    """The Amazon SQS broker with SNS publishing, whatever the backend.

    Construct ``CapoSqsBroker`` or ``AiobotocoreSqsBroker``; this class holds what they share
    and is exported for annotations and ``isinstance`` checks. The constructor only records
    the configuration; ``connect()`` (or ``start()``) builds the clients.

    Args:
        region: the AWS region; the backend reads ``AWS_REGION``, ``AWS_DEFAULT_REGION`` or
            the profile when omitted.
        endpoint_url: one endpoint for SQS and SNS, such as LocalStack or a VPC endpoint.
        account_id: the account a bare topic name belongs to; it builds the topic ARN without
            listing topics.
        connect_timeout: seconds to open a connection.
        read_timeout: seconds to wait for a response; it must exceed every subscriber's
            ``wait_time`` by 5 seconds.
        max_connections: connections per host of the SQS client; one per poll loop plus 10
            when omitted.
        graceful_timeout: seconds ``stop()`` waits for receives in flight and running
            handlers; the default lets a 20 second long poll finish.
        security: an ``AwsSecurity`` with a static key pair; the backend's default credential
            chain when omitted.
    """

    def __init__(
        self,
        *,
        region: str | None = None,
        endpoint_url: str | None = None,
        account_id: str | None = None,
        connect_timeout: float = 5.0,
        read_timeout: float = 30.0,
        max_connections: int | None = None,
        graceful_timeout: float | None = 25.0,
        decoder: Optional["CustomCallable"] = None,
        parser: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        dependencies: Sequence["Dependant"] = (),
        middlewares: Sequence["BrokerMiddleware[Any, Any]"] = (),
        routers: Iterable[SqsRegistrator] = (),
        ack_policy: AckPolicy = EMPTY,
        id_generator: IdGenerator = gen_cor_id,
        # AsyncAPI args
        specification_url: str | None = None,
        protocol: str | None = None,
        protocol_version: str | None = None,
        description: str | None = None,
        tags: Iterable["Tag | TagDict"] = (),
        security: Optional["BaseSecurity"] = None,
        # logging args
        logger: Optional["LoggerProto"] = EMPTY,
        log_level: int = logging.INFO,
        # FastDepends args
        apply_types: bool = True,
        serializer: Optional["SerializerProto"] = EMPTY,
        provider: Optional["Provider"] = None,
        context: Optional["ContextRepo"] = None,
    ) -> None:
        if type(self) is SqsBroker:
            msg = (
                "SqsBroker has no backend: construct CapoSqsBroker (extra `capo`) or "
                "AiobotocoreSqsBroker (extra `aiobotocore`)"
            )
            raise TypeError(msg)

        self._settings = ConnectionSettings(
            region=region,
            endpoint_url=endpoint_url,
            credentials=parse_security(security),
            connect_timeout=connect_timeout,
            read_timeout=read_timeout,
        )
        self._max_connections = max_connections

        if specification_url is None:
            specification_url = endpoint_url or (
                f"https://sqs.{region}.amazonaws.com"
                if region
                else "https://sqs.amazonaws.com"
            )

        super().__init__(
            routers=routers,
            config=SqsBrokerConfig(
                account_id=account_id,
                producer=SqsProducer(parser=parser, decoder=decoder),
                broker_middlewares=middlewares,
                broker_parser=parser,
                broker_decoder=decoder,
                broker_codec=codec,
                logger=make_sqs_logger_state(
                    logger=logger,
                    log_level=log_level,
                ),
                fd_config=FastDependsConfig(
                    use_fastdepends=apply_types,
                    serializer=serializer,
                    provider=provider or dependency_provider,
                    context=context or ContextRepo(),
                ),
                broker_dependencies=dependencies,
                graceful_timeout=graceful_timeout,
                ack_policy=ack_policy,
                id_generator=id_generator,
                extra_context={
                    "broker": self,
                },
            ),
            specification=BrokerSpec(
                description=description,
                url=[specification_url],
                protocol=protocol or "sqs",
                protocol_version=protocol_version,
                tags=tags,
                security=security,
            ),
        )

    @property
    def settings(self) -> ConnectionSettings:
        """The connection settings, with the SQS pool size known once connected."""
        return self._settings

    @abstractmethod
    def _make_transport(self, settings: ConnectionSettings) -> Transport:
        """The backend's transport for these settings; no I/O."""
        raise NotImplementedError

    def _pool_size(self) -> int:
        if self._max_connections is not None:
            return self._max_connections
        polls = sum(
            s._flow.polls for s in self.subscribers if isinstance(s, SqsBaseSubscriber)
        )
        return polls + EXTRA_CONNECTIONS

    @override
    async def _connect(self) -> Transport:
        settings = ConnectionSettings(
            region=self._settings.region,
            endpoint_url=self._settings.endpoint_url,
            credentials=self._settings.credentials,
            connect_timeout=self._settings.connect_timeout,
            read_timeout=self._settings.read_timeout,
            max_connections=self._pool_size(),
        )
        self._settings = settings
        transport = self._make_transport(settings)
        await transport.open()
        self.config.connect(transport)
        return transport

    @override
    async def start(self) -> None:
        await self.connect()
        c = SqsBaseSubscriber.build_log_context(None, "")
        self.config.logger.log("Connection established", logging.INFO, c)
        await super().start()

    @override
    async def stop(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Optional["TracebackType"] = None,
    ) -> None:
        # Subscribers stop first: they finish their receives, settle and return what they
        # hold through the transport that is closed after them.
        await super().stop(exc_type, exc_val, exc_tb)

        if self._connection is not None:
            transport: Transport = self._connection
            self._connection = None
            self.config.disconnect()
            await transport.close()
        else:
            self.config.disconnect()

    @override
    async def ping(self, timeout: float | None = None) -> bool:
        if self._connection is None:
            return False
        transport: Transport = self._connection
        with anyio.move_on_after(timeout or 5.0):
            try:
                await transport.get_queue_url(PING_QUEUE)
            except ServiceUnavailableError:
                return False
            except SqsError:
                # the service answered: a missing queue or a denied call proves it is there
                return True
            return True
        return False

    async def declare_queue(self, queue: str | SqsQueue) -> str:
        """Create a queue (and its dead-letter queue) unless it exists.

        Returns:
            The queue URL.
        """
        queue_ = queue if isinstance(queue, SqsQueue) else SqsQueue(queue)
        return await declare_queue(self.config.transport, queue_)

    async def declare_topic(self, topic: str | SnsTopic) -> str:
        """Create a topic unless it exists.

        Returns:
            The topic ARN.
        """
        topic_ = topic if isinstance(topic, SnsTopic) else SnsTopic(topic)
        return await declare_topic(self.config.transport, topic_)

    @override
    async def publish(
        self,
        message: "SendableMessage" = None,
        destination: "str | SqsQueue | SnsTopic" = "",
        *,
        headers: dict[str, Any] | None = None,
        correlation_id: str | None = None,
        reply_to: str = "",
        message_group_id: str | None = None,
        deduplication_id: str | None = None,
        delay: int = 0,
        timeout: float | None = None,
    ) -> str:
        """Send a message to a queue or publish it to a topic.

        Args:
            message: the message body.
            destination: a queue (name, URL, ARN or ``SqsQueue``) or a topic (``SnsTopic``
                or a topic ARN).
            headers: message attributes: ``str``, ``bytes``, ``int`` or ``float`` values.
            correlation_id: the correlation id; generated when omitted.
            reply_to: the queue (name or URL) or topic ARN a consumer replies to.
            message_group_id: the FIFO message group; required by a FIFO queue or topic.
            deduplication_id: the FIFO deduplication id; required unless the queue or topic
                deduplicates by content.
            delay: seconds before the message becomes visible, 0 to 900; standard queues
                only.
            timeout: seconds the call may take.

        Returns:
            The message id the service assigned.
        """
        cmd = SqsPublishCommand(
            message,
            destination=destination or None,
            headers=headers,
            correlation_id=correlation_id or self.config.id_generator(),
            reply_to=reply_to,
            message_group_id=message_group_id,
            deduplication_id=deduplication_id,
            delay=delay,
            timeout=timeout,
            _publish_type=PublishType.PUBLISH,
        )
        result: str = await self._basic_publish(cmd, producer=self.config.producer)
        return result

    async def publish_batch(  # type: ignore[override]
        self,
        *messages: "SendableMessage",
        destination: "str | SqsQueue | SnsTopic",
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
            BatchPublishError: some messages were not sent; it lists which, after every call
                is done.
        """
        cmd = SqsPublishCommand(
            *messages,
            destination=destination,
            headers=headers,
            correlation_id=correlation_id or self.config.id_generator(),
            reply_to=reply_to,
            message_group_id=message_group_id,
            deduplication_id=deduplication_id,
            delay=delay,
            timeout=timeout,
            _publish_type=PublishType.PUBLISH,
        )
        result: list[str] = await self._basic_publish_batch(
            cmd, producer=self.config.producer
        )
        return result

    @override
    async def request(  # type: ignore[override]
        self,
        message: "SendableMessage" = None,
        destination: "str | SqsQueue | SnsTopic" = "",
        *,
        correlation_id: str | None = None,
        timeout: float | None = None,
    ) -> Any:
        """Not available on SQS; raises ``FeatureNotSupportedException``.

        A request needs a reply queue per caller. Publish with ``reply_to`` naming a queue
        your service consumes, and consume the reply there.
        """
        cmd = SqsPublishCommand(
            message,
            destination=destination or None,
            correlation_id=correlation_id or self.config.id_generator(),
            timeout=timeout,
            _publish_type=PublishType.REQUEST,
        )
        return await self._basic_request(cmd, producer=self.config.producer)
