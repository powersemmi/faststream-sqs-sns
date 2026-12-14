from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, Optional, TypedDict, Union, cast, overload

from fastapi.datastructures import Default
from faststream._internal.constants import EMPTY
from faststream._internal.context import ContextRepo
from faststream._internal.fastapi.router import StreamRouter
from faststream._internal.types import IdGenerator
from faststream.middlewares import AckPolicy
from starlette.routing import BaseRoute
from typing_extensions import Unpack, override

from faststream_sqs_sns.message import SqsBatchRawMessage, SqsRawMessage

if TYPE_CHECKING:
    from enum import Enum

    from fast_depends.library.serializer import SerializerProto
    from fastapi import params
    from fastapi.routing import APIRoute
    from fastapi.types import IncEx
    from faststream._internal.basic_types import LoggerProto
    from faststream._internal.parser import CodecProto
    from faststream._internal.types import BrokerMiddleware, CustomCallable
    from faststream.security import BaseSecurity
    from faststream.specification.base import SpecificationFactory
    from faststream.specification.schema.extra import Tag, TagDict
    from starlette.responses import Response
    from starlette.types import ASGIApp, Lifespan

    from faststream_sqs_sns.broker.core import SqsBroker
    from faststream_sqs_sns.publisher.usecase import SqsPublisher
    from faststream_sqs_sns.schemas import FilterPolicy, SnsTopic, SqsQueue
    from faststream_sqs_sns.subscriber.settler import FlowControl
    from faststream_sqs_sns.subscriber.usecase import (
        SqsBatchSubscriber,
        SqsConcurrentSubscriber,
        SqsDefaultSubscriber,
    )

__all__ = ("SqsRouterBase", "SqsRouterOptions")


class SqsRouterOptions(TypedDict, total=False):
    """The arguments every SQS FastAPI router takes.

    They are the broker's common arguments and ``fastapi.APIRouter``'s. The broker's
    ``dependencies`` are the FastAPI ``dependencies`` here, its ``tags`` are
    ``specification_tags``, and ``apply_types``, ``provider`` and ``routers`` are left to
    FastAPI and ``include_router``.
    """

    # broker arguments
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
    middlewares: Sequence["BrokerMiddleware[Any, Any]"]
    ack_policy: AckPolicy
    id_generator: IdGenerator
    serializer: Optional["SerializerProto"]
    security: Optional["BaseSecurity"]
    logger: Optional["LoggerProto"]
    log_level: int
    # AsyncAPI arguments
    specification_url: str | None
    protocol: str | None
    protocol_version: str | None
    description: str | None
    specification: Optional["SpecificationFactory"]
    specification_tags: Iterable[Union["Tag", "TagDict"]]
    # StreamRouter options
    setup_state: bool
    schema_url: str | None
    context: ContextRepo | None
    # FastAPI arguments
    prefix: str
    tags: list[Union[str, "Enum"]] | None
    dependencies: Sequence["params.Depends"] | None
    default_response_class: type["Response"]
    responses: dict[int | str, dict[str, Any]] | None
    callbacks: list[BaseRoute] | None
    routes: list[BaseRoute] | None
    redirect_slashes: bool
    default: Optional["ASGIApp"]
    dependency_overrides_provider: Any | None
    route_class: type["APIRoute"]
    on_startup: Sequence[Callable[[], Any]] | None
    on_shutdown: Sequence[Callable[[], Any]] | None
    lifespan: Optional["Lifespan[Any]"]
    deprecated: bool | None
    include_in_schema: bool
    generate_unique_id_function: Callable[["APIRoute"], str]


class SqsRouterBase(StreamRouter[SqsRawMessage | SqsBatchRawMessage]):
    """What both SQS FastAPI routers share; use ``CapoSqsRouter`` or ``AiobotocoreSqsRouter``.

    A router builds its broker from its own arguments through ``broker_class``, so each
    backend has one router class; this one holds the arguments, ``subscriber`` and
    ``publisher``. Defaults are the broker's (``graceful_timeout`` is 25 seconds), and
    ``StreamRouter`` and ``fastapi.APIRouter`` supply their own.
    """

    broker: "SqsBroker"

    def __init__(
        self,
        *,
        backend_options: dict[str, Any],
        **kwargs: Unpack[SqsRouterOptions],
    ) -> None:
        # An explicit default here would copy the broker's and drift from it, so only what
        # the caller gave is forwarded; `backend_options` are the arguments of one backend.
        options = cast("dict[str, Any]", kwargs)
        # `StreamRouter` requires `context`; `None` makes it a repository of its own.
        options.setdefault("context", None)
        super().__init__(**backend_options, **options)

    @overload  # type: ignore[override]
    def subscriber(
        self,
        queue: "str | SqsQueue",
        *,
        topic: "str | SnsTopic | None" = None,
        filter_policy: "FilterPolicy | Mapping[str, Any] | None" = None,
        batch: Literal[False] = False,
        flow_control: Optional["FlowControl"] = None,
        # broker arguments
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Iterable["params.Depends"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        max_workers: Literal[1] = 1,
        persistent: bool = True,
        # AsyncAPI information
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
        # FastAPI args
        response_model: Any = Default(None),
        response_model_include: Optional["IncEx"] = None,
        response_model_exclude: Optional["IncEx"] = None,
        response_model_by_alias: bool = True,
        response_model_exclude_unset: bool = False,
        response_model_exclude_defaults: bool = False,
        response_model_exclude_none: bool = False,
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
        # broker arguments
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Iterable["params.Depends"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        max_workers: int = ...,
        persistent: bool = True,
        # AsyncAPI information
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
        # FastAPI args
        response_model: Any = Default(None),
        response_model_include: Optional["IncEx"] = None,
        response_model_exclude: Optional["IncEx"] = None,
        response_model_by_alias: bool = True,
        response_model_exclude_unset: bool = False,
        response_model_exclude_defaults: bool = False,
        response_model_exclude_none: bool = False,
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
        # broker arguments
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Iterable["params.Depends"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        max_workers: Literal[1] = 1,
        persistent: bool = True,
        # AsyncAPI information
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
        # FastAPI args
        response_model: Any = Default(None),
        response_model_include: Optional["IncEx"] = None,
        response_model_exclude: Optional["IncEx"] = None,
        response_model_by_alias: bool = True,
        response_model_exclude_unset: bool = False,
        response_model_exclude_defaults: bool = False,
        response_model_exclude_none: bool = False,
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
        # broker arguments
        ack_policy: AckPolicy = EMPTY,
        no_reply: bool = False,
        dependencies: Iterable["params.Depends"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        codec: Optional["CodecProto"] = None,
        max_workers: int = 1,
        persistent: bool = True,
        # AsyncAPI information
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
        # FastAPI args
        response_model: Any = Default(None),
        response_model_include: Optional["IncEx"] = None,
        response_model_exclude: Optional["IncEx"] = None,
        response_model_by_alias: bool = True,
        response_model_exclude_unset: bool = False,
        response_model_exclude_defaults: bool = False,
        response_model_exclude_none: bool = False,
    ) -> "SqsDefaultSubscriber | SqsConcurrentSubscriber | SqsBatchSubscriber":
        return cast(
            "SqsDefaultSubscriber | SqsConcurrentSubscriber | SqsBatchSubscriber",
            super().subscriber(
                # The base annotates the name as a string; the broker's registrator it forwards
                # to takes an `SqsQueue` as well.
                queue,  # type: ignore[arg-type]
                topic=topic,
                filter_policy=filter_policy,
                batch=batch,
                flow_control=flow_control,
                ack_policy=ack_policy,
                no_reply=no_reply,
                dependencies=dependencies,
                parser=parser,
                decoder=decoder,
                codec=codec,
                max_workers=max_workers,
                persistent=persistent,
                title=title,
                description=description,
                include_in_schema=include_in_schema,
                # FastAPI args
                response_model=response_model,
                response_model_include=response_model_include,
                response_model_exclude=response_model_exclude,
                response_model_by_alias=response_model_by_alias,
                response_model_exclude_unset=response_model_exclude_unset,
                response_model_exclude_defaults=response_model_exclude_defaults,
                response_model_exclude_none=response_model_exclude_none,
            ),
        )

    @override
    def publisher(  # type: ignore[override]
        self,
        destination: "str | SqsQueue | SnsTopic",
        *,
        headers: dict[str, Any] | None = None,
        message_group_id: str | None = None,
        persistent: bool = True,
        # AsyncAPI information
        title: str | None = None,
        description: str | None = None,
        schema: Any | None = None,
        include_in_schema: bool = True,
    ) -> "SqsPublisher":
        return self.broker.publisher(
            destination,
            headers=headers,
            message_group_id=message_group_id,
            persistent=persistent,
            title=title,
            description=description,
            schema=schema,
            include_in_schema=include_in_schema,
        )
