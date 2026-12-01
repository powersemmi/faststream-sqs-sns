from tests.asyncapi.base.v2_6_0.arguments import ArgumentsTestcase
from tests.asyncapi.sqs.broker import SpecBroker


class TestArguments(ArgumentsTestcase):
    broker_class = SpecBroker
