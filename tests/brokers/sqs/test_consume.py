import pytest

from tests.brokers.base.consume import BrokerRealConsumeTestcase

from .basic import SqsTestcaseConfig


@pytest.mark.connected()
@pytest.mark.aws()
@pytest.mark.asyncio()
class TestConsume(SqsTestcaseConfig, BrokerRealConsumeTestcase):
    pass
