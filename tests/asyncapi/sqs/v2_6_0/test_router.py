from typing import Any

from faststream.specification.base import Specification

from faststream_sqs_sns import SqsPublisher, SqsRoute, SqsRouter
from tests.asyncapi.base.v2_6_0.arguments import ArgumentsTestcase
from tests.asyncapi.base.v2_6_0.publisher import PublisherTestcase
from tests.asyncapi.base.v2_6_0.router import RouterTestcase
from tests.asyncapi.sqs.broker import SpecBroker


class TestRouter(RouterTestcase):
    broker_class = SpecBroker
    router_class = SqsRouter
    route_class = SqsRoute
    publisher_class = SqsPublisher


class TestRouterArguments(ArgumentsTestcase):
    broker_class = SqsRouter

    def get_spec(self, *broker: Any) -> Specification:
        spec: Specification = super().get_spec(SpecBroker(routers=broker))
        return spec


class TestRouterPublisher(PublisherTestcase):
    broker_class = SqsRouter

    def get_spec(self, *broker: Any) -> Specification:
        spec: Specification = super().get_spec(SpecBroker(routers=broker))
        return spec
