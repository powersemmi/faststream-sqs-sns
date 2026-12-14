from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Optional

from faststream._internal.broker.router import (
    ArgsContainer,
    BrokerRouter,
    SubscriberRoute,
)
from faststream._internal.constants import EMPTY
from faststream.middlewares import AckPolicy

from faststream_sqs_sns.broker.config import SqsBrokerConfig

from .registrator import SqsRegistrator

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant
    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import BrokerMiddleware, CustomCallable

    from faststream_sqs_sns.schemas import FilterPolicy, SnsTopic, SqsQueue
    from faststream_sqs_sns.subscriber.settler import FlowControl


class SqsPublisher(ArgsContainer):
    """Delayed publisher registration: the arguments of ``SqsRegistrator.publisher``."""

    def __init__(
        self,
        destination: "str | SqsQueue | SnsTopic",
        *,
        message_group_id: str | None = None,
        headers: dict[str, Any] | None = None,
        persistent: bool = True,
        title: str | None = None,
        description: str | None = None,
        schema: Any | None = None,
        include_in_schema: bool = True,
    ) -> None:
        super().__init__(
            destination,
            message_group_id=message_group_id,
            headers=headers,
            persistent=persistent,
            title=title,
            description=description,
            schema=schema,
            include_in_schema=include_in_schema,
        )


class SqsRoute(SubscriberRoute):
    """Delayed subscriber registration: the arguments of ``SqsRegistrator.subscriber``."""

    def __init__(
        self,
        call: Callable[..., "SendableMessage"]
        | Callable[..., Awaitable["SendableMessage"]],
        queue: "str | SqsQueue",
        *,
        topic: "str | SnsTopic | None" = None,
        filter_policy: "FilterPolicy | Mapping[str, Any] | None" = None,
        batch: bool = False,
        publishers: Iterable[SqsPublisher] = (),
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
    ) -> None:
        super().__init__(
            call,
            queue,
            publishers=publishers,
            batch=batch,
            persistent=persistent,
            topic=topic,
            filter_policy=filter_policy,
            flow_control=flow_control,
            ack_policy=ack_policy,
            no_reply=no_reply,
            dependencies=dependencies,
            parser=parser,
            decoder=decoder,
            codec=codec,
            max_workers=max_workers,
            title=title,
            description=description,
            include_in_schema=include_in_schema,
        )


class SqsRouter(
    SqsRegistrator,
    BrokerRouter[Any, SqsBrokerConfig],
):
    """A group of subscribers and publishers to include into an SQS broker.

    ``prefix`` is prepended to the queue and topic names it declares; URLs and ARNs are kept
    as they are.
    """

    def __init__(
        self,
        prefix: str = "",
        handlers: Iterable[SqsRoute] = (),
        *,
        dependencies: Sequence["Dependant"] = (),
        middlewares: Sequence["BrokerMiddleware[Any, Any]"] = (),
        routers: Iterable[SqsRegistrator] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        include_in_schema: bool | None = None,
        ack_policy: AckPolicy = EMPTY,
    ) -> None:
        super().__init__(
            handlers=handlers,
            config=SqsBrokerConfig(
                prefix=prefix,
                ack_policy=ack_policy,
                broker_dependencies=dependencies,
                broker_middlewares=middlewares,
                broker_parser=parser,
                broker_decoder=decoder,
                include_in_schema=include_in_schema,
            ),
            routers=routers,
        )
