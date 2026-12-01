# mypy: disable-error-code="untyped-decorator"
# `router_class` is held as `Any` by the shared testcases, so their decorators are untyped here.
import inspect
from typing import Annotated, Any
from unittest.mock import Mock

import pytest
from fastapi import Depends, FastAPI, Header
from fastapi.testclient import TestClient
from faststream import Response
from faststream.exceptions import FeatureNotSupportedException

from faststream_sqs_sns import (
    AiobotocoreSqsBroker,
    AwsSecurity,
    CapoSqsBroker,
    SqsPublisher,
    SqsRoute,
    SqsRouter as BrokerRouter,
)
from faststream_sqs_sns.broker.core import SqsBroker, SqsBrokerOptions
from faststream_sqs_sns.fastapi import AiobotocoreSqsRouter, CapoSqsRouter
from faststream_sqs_sns.fastapi.fastapi import SqsRouterOptions
from tests.brokers.base.fastapi import FastAPILocalTestcase, FastAPITestcase
from tests.brokers.base.option_surface import (
    assert_every_level_takes_the_options_the_broker_takes,
)
from tests.conftest import LOCALSTACK_ENDPOINT, REGION

from .basic import SqsMemoryTestcaseConfig, SqsTestcaseConfig, _current

RouterClass = type[CapoSqsRouter] | type[AiobotocoreSqsRouter]
ROUTERS: tuple[tuple[RouterClass, type[SqsBroker]], ...] = (
    (CapoSqsRouter, CapoSqsBroker),
    (AiobotocoreSqsRouter, AiobotocoreSqsBroker),
)
# The broker's own arguments the router leaves to FastAPI: its `dependencies` and `tags` are
# the FastAPI ones, `routers` is `include_router`, and FastAPI applies the types.
LEFT_TO_FASTAPI = {"dependencies", "tags", "routers", "apply_types", "provider"}


@pytest.mark.parametrize(("router_class", "broker_class"), ROUTERS)
def test_router_builds_its_broker_class(
    router_class: RouterClass, broker_class: type[SqsBroker]
) -> None:
    router = router_class()

    assert type(router.broker) is broker_class


def test_capo_router_hands_its_backend_arguments_to_the_broker() -> None:
    provider = object()

    router = CapoSqsRouter(
        credentials_provider=provider, retry_mode="adaptive", retry_max_attempts=7
    )

    broker = router.broker
    assert broker._credentials_provider is provider
    assert broker._retry_mode == "adaptive"
    assert broker._retry_max_attempts == 7


def test_aiobotocore_router_hands_its_backend_arguments_to_the_broker() -> None:
    from aiobotocore.session import get_session  # ruff: ignore[import-outside-top-level]
    from botocore.config import Config  # ruff: ignore[import-outside-top-level]

    session = get_session()
    config = Config(retries={"max_attempts": 2})

    router = AiobotocoreSqsRouter(session=session, config=config)

    broker = router.broker
    assert broker._session is session
    assert broker._botocore_config is config


@pytest.mark.parametrize(("router_class", "broker_class"), ROUTERS)
def test_router_hands_the_common_arguments_to_the_broker(
    router_class: RouterClass, broker_class: type[SqsBroker]
) -> None:
    security = AwsSecurity("key", "secret")

    router = router_class(
        region="eu-west-1",
        endpoint_url="http://sqs.example:4566",
        account_id="123456789012",
        max_connections=3,
        graceful_timeout=7.5,
        read_timeout=40.0,
        connect_timeout=2.0,
        security=security,
        specification_tags=({"name": "sqs"},),
    )

    broker = router.broker
    assert broker._settings.region == "eu-west-1"
    assert broker._settings.endpoint_url == "http://sqs.example:4566"
    assert broker._settings.read_timeout == pytest.approx(40.0)
    assert broker._settings.connect_timeout == pytest.approx(2.0)
    assert broker._max_connections == 3
    assert broker.config.broker_config.account_id == "123456789012"
    assert broker.config.broker_config.graceful_timeout == pytest.approx(7.5)


@pytest.mark.parametrize(("router_class", "broker_class"), ROUTERS)
def test_router_defaults_are_the_brokers(
    router_class: RouterClass, broker_class: type[SqsBroker]
) -> None:
    router = router_class()
    broker = broker_class()

    assert router.broker.config.broker_config.graceful_timeout == pytest.approx(25.0)
    assert (
        router.broker.config.broker_config.graceful_timeout
        == broker.config.broker_config.graceful_timeout
    )
    assert router.broker._settings.read_timeout == broker._settings.read_timeout
    assert router.broker._settings.connect_timeout == broker._settings.connect_timeout


def test_router_options_cover_every_common_broker_option() -> None:
    broker_options = set(SqsBrokerOptions.__annotations__)
    router_options = set(SqsRouterOptions.__annotations__)

    # `tags` is spelled `specification_tags` by the router, which keeps FastAPI's `tags`
    assert broker_options - router_options == {"apply_types", "provider", "routers"}
    assert {"specification_tags", "dependencies", "tags"} <= router_options


@pytest.mark.parametrize(("router_class", "broker_class"), ROUTERS)
def test_router_options_are_the_broker_parameters(
    router_class: RouterClass, broker_class: type[SqsBroker]
) -> None:
    # Everything the broker's constructor takes is a router option, so a new broker argument
    # cannot be left out of the router unnoticed.
    broker_parameters = {
        name
        for name, parameter in inspect.signature(broker_class.__init__).parameters.items()
        if parameter.kind is parameter.KEYWORD_ONLY
    }
    # the backend's own arguments are the router's explicit parameters
    router_parameters = {
        name
        for name, parameter in inspect.signature(router_class.__init__).parameters.items()
        if parameter.kind is parameter.KEYWORD_ONLY
    }
    router_options = set(SqsRouterOptions.__annotations__) | router_parameters

    assert broker_parameters - LEFT_TO_FASTAPI <= router_options


def test_fastapi_router_takes_the_options_the_broker_takes() -> None:
    for router_class, broker_class in ROUTERS:
        assert_every_level_takes_the_options_the_broker_takes(
            broker_class,
            router_class,
            SqsRoute,
            SqsPublisher,
        )


class LiveStreamRouter:
    """Builds the router of the backend under test, aimed at LocalStack."""

    def __new__(cls, *args: Any, **kwargs: Any) -> Any:
        router_class = CapoSqsRouter if _current[0] == "capo" else AiobotocoreSqsRouter
        kwargs.setdefault("region", REGION)
        kwargs.setdefault("endpoint_url", LOCALSTACK_ENDPOINT)
        kwargs.setdefault("security", AwsSecurity("test", "test"))
        kwargs.setdefault("graceful_timeout", 5.0)
        return router_class(*args, **kwargs)


@pytest.mark.connected()
@pytest.mark.aws()
class TestRouter(SqsTestcaseConfig, FastAPITestcase):
    router_class = LiveStreamRouter
    broker_router_class = BrokerRouter


# SQS has no request/reply, so the base cases that read a handler result through
# `broker.request` are restated over `publish` and the subscriber mock; the scenario each one
# covers stays the same.
class _RouterLocalCases(SqsMemoryTestcaseConfig, FastAPILocalTestcase):
    broker_router_class = BrokerRouter

    async def test_base(self, queue: str) -> None:
        router = self.router_class()

        app = FastAPI()
        app.include_router(router)

        args, kwargs = self.get_subscriber_params(queue)

        @router.subscriber(*args, **kwargs)
        async def hello() -> str:
            return "hi"

        async with self.patch_broker(router.broker) as br:
            with TestClient(app) as client:
                assert client.app_state["broker"] is br

                await br.publish("hi", queue)
                hello.mock.assert_called_once_with("hi")

    async def test_request(self, queue: str) -> None:
        router = self.router_class(setup_state=False)

        app = FastAPI()

        args, kwargs = self.get_subscriber_params(queue)

        @router.subscriber(*args, **kwargs)
        async def hello() -> Any:
            return Response("Hi!", headers={"x-header": "test"})

        async with self.patch_broker(router.broker) as br:
            with TestClient(app) as client:
                assert not client.app_state.get("broker")

                with pytest.raises(FeatureNotSupportedException):
                    await br.request("hi", queue, timeout=0.5)

    async def test_base_without_state(self, queue: str) -> None:
        router = self.router_class(setup_state=False)

        app = FastAPI()

        args, kwargs = self.get_subscriber_params(queue)

        @router.subscriber(*args, **kwargs)
        async def hello() -> str:
            return "hi"

        async with self.patch_broker(router.broker) as br:
            with TestClient(app) as client:
                assert not client.app_state.get("broker")

                await br.publish("hi", queue)
                hello.mock.assert_called_once_with("hi")

    async def test_headers(self, queue: str) -> None:
        router = self.router_class()
        seen: list[str] = []

        args, kwargs = self.get_subscriber_params(queue)

        @router.subscriber(*args, **kwargs)
        async def hello(w: Any = Header()) -> None:
            seen.append(w)

        async with self.patch_broker(router.broker) as br:
            await br.publish("", queue, headers={"w": "hi"})

        assert seen == ["hi"]

    async def test_depends(self, mock: Mock, queue: str) -> None:
        router = self.router_class()

        def dep(a: Any) -> Any:
            mock.dep(a)
            return a

        args, kwargs = self.get_subscriber_params(queue)

        @router.subscriber(*args, **kwargs)
        async def hello(a: Any, w: Any = Depends(dep)) -> None:
            mock.handler(w)

        async with self.patch_broker(router.broker) as br:
            await br.publish({"a": "hi"}, queue)

        mock.dep.assert_called_once_with("hi")
        mock.handler.assert_called_once_with("hi")

    async def test_mixed_depends(self, mock: Mock, queue: str) -> None:
        router = self.router_class()

        def dep(a: str) -> str:
            mock.dep(a)
            return a

        args, kwargs = self.get_subscriber_params(queue)

        @router.subscriber(*args, **kwargs)
        async def hello(a: str, w: Annotated[str, Depends(dep)]) -> None:
            mock.handler(w)

        async with self.patch_broker(router.broker) as br:
            await br.publish({"a": "hi"}, queue)

        mock.dep.assert_called_once_with("hi")
        mock.handler.assert_called_once_with("hi")

    async def test_yield_depends(self, mock: Mock, queue: str) -> None:
        router = self.router_class()

        def dep(a: Any) -> Any:
            mock.start()
            yield a
            mock.close()

        args, kwargs = self.get_subscriber_params(queue)

        @router.subscriber(*args, **kwargs)
        async def hello(a: Any, w: Any = Depends(dep)) -> None:
            mock.inside(started=mock.start.call_count, closed=mock.close.call_count)

        async with self.patch_broker(router.broker) as br:
            await br.publish({"a": "hi"}, queue)

        # the dependency is open while the handler runs and closed after it
        mock.inside.assert_called_once_with(started=1, closed=0)
        mock.start.assert_called_once()
        mock.close.assert_called_once()

    async def test_router_depends(self, mock: Mock, queue: str) -> None:
        def mock_dep() -> None:
            mock()

        router = self.router_class(dependencies=(Depends(mock_dep, use_cache=False),))

        args, kwargs = self.get_subscriber_params(queue)

        @router.subscriber(*args, **kwargs)
        async def hello(a: Any) -> None: ...

        async with self.patch_broker(router.broker) as br:
            await br.publish("hi", queue)
            hello.mock.assert_called_once_with("hi")

        mock.assert_called_once()

    async def test_subscriber_depends(self, mock: Mock, queue: str) -> None:
        def mock_dep() -> None:
            mock()

        router = self.router_class()

        args, kwargs = self.get_subscriber_params(
            queue,
            dependencies=(Depends(mock_dep, use_cache=False),),
        )

        @router.subscriber(*args, **kwargs)
        async def hello(a: Any) -> None: ...

        async with self.patch_broker(router.broker) as br:
            await br.publish("hi", queue)
            hello.mock.assert_called_once_with("hi")

        mock.assert_called_once()

    async def test_include(self, queue: str) -> None:
        router = self.router_class()
        router2 = self.broker_router_class()

        app = FastAPI()

        args, kwargs = self.get_subscriber_params(queue)

        @router.subscriber(*args, **kwargs)
        async def hello() -> None: ...

        args2, kwargs2 = self.get_subscriber_params(queue + "1")

        @router2.subscriber(*args2, **kwargs2)
        async def hello_router2() -> None: ...

        router.include_router(router2)
        app.include_router(router)

        async with self.patch_broker(router.broker) as br:
            with TestClient(app) as client:
                assert client.app_state["broker"] is br

                await br.publish("hi", queue)
                await br.publish("hi", queue + "1")

                hello.mock.assert_called_once_with("hi")
                hello_router2.mock.assert_called_once_with("hi")

    async def test_dependency_overrides(self, mock: Mock, queue: str) -> None:
        router = self.router_class()

        def dep1() -> None:
            raise AssertionError

        def dep2() -> None:
            mock()

        app = FastAPI()
        app.dependency_overrides[dep1] = dep2

        args, kwargs = self.get_subscriber_params(queue)

        @router.subscriber(*args, **kwargs)
        async def hello_router2(dep: None = Depends(dep1)) -> None: ...

        app.include_router(router)

        async with self.patch_broker(router.broker) as br:
            with TestClient(app) as client:
                assert client.app_state["broker"] is br

                await br.publish("hi", queue)
                hello_router2.mock.assert_called_once_with("hi")

        mock.assert_called_once()


class TestCapoRouterLocal(_RouterLocalCases):
    router_class = CapoSqsRouter


class TestAiobotocoreRouterLocal(_RouterLocalCases):
    router_class = AiobotocoreSqsRouter
