import pytest

from faststream_sqs_sns import CapoSqsBroker, SqsPublisher, SqsRoute
from tests.brokers.base.include_router import (
    IncludePublisherTestcase,
    IncludeSubscriberTestcase,
)
from tests.brokers.base.router import RouterLocalTestcase, RouterTestcase

from .basic import SqsMemoryTestcaseConfig, SqsTestcaseConfig


@pytest.mark.connected()
@pytest.mark.aws()
@pytest.mark.asyncio()
class TestRouter(SqsTestcaseConfig, RouterTestcase):
    route_class = SqsRoute
    publisher_class = SqsPublisher


@pytest.mark.asyncio()
class TestRouterLocal(SqsMemoryTestcaseConfig, RouterLocalTestcase):
    route_class = SqsRoute
    publisher_class = SqsPublisher


class TestIncludeSubscriber(SqsMemoryTestcaseConfig, IncludeSubscriberTestcase):
    pass


class TestIncludePublisher(SqsMemoryTestcaseConfig, IncludePublisherTestcase):
    pass


def test_include_router_refuses_a_foreign_router() -> None:
    broker = CapoSqsBroker()

    with pytest.raises(TypeError, match="SqsRegistrator, got object"):
        broker.include_router(object())  # type: ignore[arg-type]
