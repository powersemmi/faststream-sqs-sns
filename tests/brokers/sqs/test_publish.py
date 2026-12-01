import pytest

from faststream_sqs_sns.exceptions import QueueNotFoundError
from tests.brokers.base.publish import BrokerPublishTestcase

from .basic import SqsTestcaseConfig


@pytest.mark.connected()
@pytest.mark.aws()
@pytest.mark.asyncio()
class TestPublish(SqsTestcaseConfig, BrokerPublishTestcase):
    async def test_publisher_after_connect(self, queue: str) -> None:
        # SQS refuses a send to a queue nobody created.
        async with self.patch_broker(self.get_broker()) as br:
            with pytest.raises(QueueNotFoundError):
                await br.publisher(queue).publish(None)
