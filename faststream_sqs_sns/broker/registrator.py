from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, Optional, cast

from faststream._internal.broker.registrator import Registrator
from faststream._internal.constants import EMPTY
from faststream.middlewares import AckPolicy
from typing_extensions import overload, override

from faststream_sqs_sns.broker.config import SqsBrokerConfig
from faststream_sqs_sns.publisher.factory import create_publisher
from faststream_sqs_sns.subscriber.factory import create_subscriber

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import BrokerMiddleware, CustomCallable

    from faststream_sqs_sns.publisher.usecase import SqsPublisher
    from faststream_sqs_sns.schemas import FilterPolicy, SnsTopic, SqsQueue
    from faststream_sqs_sns.subscriber.settler import FlowControl
    from faststream_sqs_sns.subscriber.usecase import (
        SqsBatchSubscriber,
        SqsConcurrentSubscriber,
        SqsDefaultSubscriber,
    )


class SqsRegistrator(Registrator[Any, SqsBrokerConfig]):
    """Includable to an SQS broker router."""

    @overload  # type: ignore[override]
    def subscriber(
        self,
        queue: "str | SqsQueue",
        *,
        topic: "str | SnsTopic | None" = None,
        filter_policy: "FilterPolicy | Mapping[str, Any] | None" = None,
        batch: Literal[False] = False,
        flow_control: Optional["FlowControl"] = None,
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Sequence["Dependant"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        max_workers: Literal[1] = 1,
        persistent: bool = True,
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
    ) -> "SqsDefaultSubscriber": ...

    @overload
    def subscriber(
        self,
        queue: "str | SqsQueue",
        *,
        topic: "str | SnsTopic | None" = None,
        filter_policy: "FilterPolicy | Mapping[str, Any] | None" = None,
        batch: Literal[False] = False,
        flow_control: Optional["FlowControl"] = None,
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Sequence["Dependant"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        max_workers: int = ...,
        persistent: bool = True,
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
    ) -> "SqsConcurrentSubscriber": ...

    @overload
    def subscriber(
        self,
        queue: "str | SqsQueue",
        *,
        topic: "str | SnsTopic | None" = None,
        filter_policy: "FilterPolicy | Mapping[str, Any] | None" = None,
        batch: Literal[True],
        flow_control: Optional["FlowControl"] = None,
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Sequence["Dependant"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        max_workers: Literal[1] = 1,
        persistent: bool = True,
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
    ) -> "SqsBatchSubscriber": ...

    @override
    def subscriber(
        self,
        queue: "str | SqsQueue",
        *,
        topic: "str | SnsTopic | None" = None,
        filter_policy: "FilterPolicy | Mapping[str, Any] | None" = None,
        batch: bool = False,
        flow_control: Optional["FlowControl"] = None,
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Sequence["Dependant"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        max_workers: int = 1,
        persistent: bool = True,
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
    ) -> "SqsDefaultSubscriber | SqsConcurrentSubscriber | SqsBatchSubscriber":
        """Subscribe a handler to an SQS queue.

        Args:
            queue: the queue to read, a name, URL, ARN or a declaration.
            topic: an SNS topic the queue is subscribed to. When the queue is declared, the
                queue is subscribed to it with raw delivery (and the topic is created when
                it is declared too); otherwise it documents where messages come from.
            filter_policy: the SNS filter policy of that subscription, a ``FilterPolicy``
                or a mapping matched on message attributes. The subscription carries it
                when the queue is declared, and a changed or removed policy is applied to
                an existing subscription at start; ``TestSqsBroker`` routes topic publishes
                by it. Needs ``topic``.
            batch: hand the messages of each receive to the handler as one list.
            flow_control: polling, in-flight and settlement settings.
            ack_policy: when the message is settled; ``NACK_ON_ERROR`` by default.
            no_reply: whether to skip publishing the handler result to ``reply_to``.
            dependencies: dependencies applied to the handler.
            parser: a parser to map received messages to FastStream messages.
            decoder: a function to decode message bodies.
            codec: a codec object for the body.
            max_workers: messages handled at once.
            persistent: whether to keep the subscriber across broker restarts.
            title: AsyncAPI subscriber object title.
            description: AsyncAPI subscriber object description.
            include_in_schema: whether to include the operation in the AsyncAPI schema.
        """
        subscriber = create_subscriber(
            queue=queue,
            topic=topic,
            filter_policy=filter_policy,
            batch=batch,
            flow_control=flow_control,
            ack_policy=ack_policy,
            no_reply=no_reply,
            config=cast("SqsBrokerConfig", self.config),
            max_workers=max_workers,
            title_=title,
            description_=description,
            include_in_schema=include_in_schema,
        )

        super().subscriber(subscriber, persistent=persistent)

        return subscriber.add_call(
            parser_=parser or self._parser,
            decoder_=decoder or self._decoder,
            codec_=codec,
            dependencies_=dependencies,
        )

    @override
    def publisher(  # type: ignore[override]
        self,
        destination: "str | SqsQueue | SnsTopic",
        *,
        headers: dict[str, Any] | None = None,
        message_group_id: str | None = None,
        persistent: bool = True,
        title: str | None = None,
        description: str | None = None,
        schema: Any | None = None,
        include_in_schema: bool = True,
    ) -> "SqsPublisher":
        """Create a publisher object for an SQS queue or an SNS topic.

        Args:
            destination: a queue (name, URL, ARN or ``SqsQueue``) or a topic (``SnsTopic``
                or a topic ARN).
            headers: attributes added to every message.
            message_group_id: the FIFO message group of every message, unless a call sets
                another.
            persistent: whether to keep the publisher across broker restarts.
            title: AsyncAPI publisher object title.
            description: AsyncAPI publisher object description.
            schema: AsyncAPI publishing message type.
            include_in_schema: whether to include the operation in the AsyncAPI schema.
        """
        publisher = create_publisher(
            destination=destination,
            headers=headers,
            message_group_id=message_group_id,
            broker_config=cast("SqsBrokerConfig", self.config),
            title_=title,
            description_=description,
            schema_=schema,
            include_in_schema=include_in_schema,
        )
        super().publisher(publisher, persistent=persistent)
        return publisher

    @override
    def include_router(
        self,
        router: "SqsRegistrator",  # type: ignore[override]
        *,
        prefix: str = "",
        dependencies: Sequence["Dependant"] = (),
        middlewares: Sequence["BrokerMiddleware[Any, Any]"] = (),
        include_in_schema: bool | None = None,
    ) -> None:
        if not isinstance(router, SqsRegistrator):
            msg = (
                f"Router must be an instance of SqsRegistrator, "
                f"got {type(router).__name__} instead."
            )
            raise TypeError(msg)

        super().include_router(
            router,
            prefix=prefix,
            dependencies=dependencies,
            middlewares=middlewares,
            include_in_schema=include_in_schema,
        )
