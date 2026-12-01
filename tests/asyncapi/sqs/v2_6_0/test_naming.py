from tests.asyncapi.base.v2_6_0.naming import NamingTestCase
from tests.asyncapi.sqs.broker import SpecBroker


class TestNaming(NamingTestCase):
    broker_class = SpecBroker
