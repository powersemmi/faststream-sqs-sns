from tests.asyncapi.base.v3_0_0.naming import NamingTestCase
from tests.asyncapi.sqs.broker import SpecBroker


class TestNaming(NamingTestCase):
    broker_class = SpecBroker
