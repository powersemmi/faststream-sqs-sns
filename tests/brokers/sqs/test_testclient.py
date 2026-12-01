import asyncio
from typing import Any

import anyio
import pytest
from faststream.exceptions import FeatureNotSupportedException

from faststream_sqs_sns import SqsQueue
from faststream_sqs_sns.testing import InMemoryProducer
from tests.brokers.base.testclient import BrokerTestclientTestcase
from tests.tools import spy_decorator

from .basic import SqsMemoryTestcaseConfig


@pytest.mark.asyncio()
class TestTestclient(SqsMemoryTestcaseConfig, BrokerTestclientTestcase):
    def get_fake_producer_class(self) -> type:
        return InMemoryProducer

    @pytest.fixture()
    def fake_producer_cls(self) -> type:
        return InMemoryProducer

    @pytest.mark.connected()
    async def test_broker_with_real_patches_publishers_and_subscribers(
        self, queue: str
    ) -> None:
        # A real send needs its queue: the publisher declares it, and the queue the test
        # broker reads it through is the same.
        test_broker = self.get_broker()
        publisher = test_broker.publisher(
            SqsQueue(f"{queue}1", declare=True, wait_time=1)
        )

        @test_broker.subscriber(SqsQueue(queue, declare=True, wait_time=1))
        async def m(msg: Any) -> None:
            await publisher.publish(f"response: {msg}")

        async with self.patch_broker(test_broker, with_real=True) as br:
            await br.publish("hello", queue)
            await m.wait_call(self.timeout)
            m.mock.assert_called_once_with("hello")

            with anyio.fail_after(self.timeout):
                while not publisher.mock.called:  # ruff: ignore[async-busy-wait]
                    await asyncio.sleep(0.1)

            publisher.mock.assert_called_once_with("response: hello")

    @pytest.mark.connected()
    async def test_broker_with_real_stops_fake_subscribers(self, queue: str) -> None:
        test_broker = self.get_broker()
        # the fake subscriber reads the queue the publisher declares
        test_broker.publisher(SqsQueue(queue, declare=True, wait_time=1))

        test_client: Any = self.patch_broker(test_broker, with_real=True)
        async with test_client:
            (fake,) = test_client._fake_subscribers
            fake.stop = spy_decorator(fake.stop)

        fake.stop.mock.assert_awaited_once()

    async def test_publisher_response_with_model(self, queue: str) -> None:
        # `request()` is not part of SQS, so the test broker refuses it like the real one.
        with pytest.raises(FeatureNotSupportedException):
            await super().test_publisher_response_with_model(queue)
