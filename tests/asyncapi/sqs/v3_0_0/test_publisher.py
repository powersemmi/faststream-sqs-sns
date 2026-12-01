from tests.asyncapi.base.v3_0_0.publisher import PublisherTestcase
from tests.asyncapi.sqs.broker import SpecBroker


class TestPublisher(PublisherTestcase):
    broker_class = SpecBroker
