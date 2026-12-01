import asyncio
from typing import Any
from unittest.mock import MagicMock

import pytest
from faststream.exceptions import FeatureNotSupportedException, IgnoredException
from faststream.message import AckStatus
from faststream.prometheus.consts import PROCESSING_STATUS_BY_HANDLER_EXCEPTION_MAP
from faststream.prometheus.types import ProcessingStatus
from prometheus_client import CollectorRegistry

from faststream_sqs_sns import SnsTopic
from faststream_sqs_sns.message import SqsMessage, SqsRawMessage
from faststream_sqs_sns.prometheus.provider import SqsMetricsSettingsProvider
from tests.opentelemetry.sqs.test_sqs import batch_message, received
from tests.prometheus.basic import (
    LocalMetricsSettingsProviderTestcase,
    LocalPrometheusTestcase,
)

from .basic import SqsPrometheusSettings


def samples(registry: CollectorRegistry, name: str) -> list[Any]:
    return [
        sample
        for metric in registry.collect()
        if metric.name == name
        for sample in metric.samples
    ]


@pytest.mark.asyncio()
class TestPrometheus(SqsPrometheusSettings, LocalPrometheusTestcase):
    async def test_metrics(
        self,
        queue: str,
        status: AckStatus,
        exception_class: type[Exception] | None,
        event: asyncio.Event,
    ) -> None:
        if exception_class not in {Exception, IgnoredException}:
            await super().test_metrics(queue, status, exception_class, event)
            return

        # In process the handler's exception reaches the publishing call, as FastStream's
        # test client raises it there, so the publish metrics differ from a live run. Here:
        # the exception surfaces and the processing metric records the mapped status.
        registry = CollectorRegistry()
        broker = self.get_broker(
            apply_types=True, middlewares=(self.get_middleware(registry=registry),)
        )

        async def handler(m: Any) -> None:
            raise exception_class

        broker.subscriber(*self.get_subscriber_params(queue)[0])(handler)

        async with broker:
            await broker.start()
            with pytest.raises(exception_class):
                await broker.publish("hello", queue)

        expected = (
            PROCESSING_STATUS_BY_HANDLER_EXCEPTION_MAP.get(exception_class)
            or ProcessingStatus.error
        )
        statuses = [
            s.labels["status"]
            for s in samples(registry, "faststream_received_processed_messages")
            if s.name.endswith("_total")
        ]
        assert statuses == [expected.value]

    # the same cases as the shared test, which an override does not inherit
    test_metrics.pytestmark = LocalPrometheusTestcase.test_metrics.pytestmark  # type: ignore[attr-defined]

    async def test_rpc_request(self, queue: str) -> None:
        # SQS has no request/reply: the metrics of a request cannot exist.
        broker = self.get_broker(
            middlewares=(self.get_middleware(registry=CollectorRegistry()),)
        )
        async with self.patch_broker(broker) as br:
            await br.start()
            with pytest.raises(FeatureNotSupportedException):
                await br.request("", queue)

    async def test_topic_publish_is_labelled_by_topic_name(self) -> None:
        registry = CollectorRegistry()
        broker = self.get_broker(middlewares=(self.get_middleware(registry=registry),))
        async with broker:
            await broker.start()
            await broker.publish(
                "a", SnsTopic("arn:aws:sns:us-east-1:000000000000:orders-topic")
            )

        published = [
            s
            for s in samples(registry, "faststream_published_messages")
            if s.name.endswith("_total")
        ]
        assert [s.labels["destination"] for s in published] == ["orders-topic"]


class TestMetricsSettingsProvider(
    SqsPrometheusSettings, LocalMetricsSettingsProviderTestcase
):
    def test_batch_delivery_counts_messages(self) -> None:
        # The in-process broker hands a batch handler one message per receive, so a larger
        # receive is built by hand.
        attrs = SqsMetricsSettingsProvider().get_consume_attrs_from_message(
            batch_message(None, None, None)
        )
        assert attrs == {
            "destination_name": "orders",
            "message_size": 3,
            "messages_count": 3,
        }

    def test_single_delivery_counts_one(self) -> None:
        msg = SqsMessage(
            raw_message=SqsRawMessage(received("id"), "orders", "", MagicMock()),
            body=b"xy",
            message_id="id",
        )
        attrs = SqsMetricsSettingsProvider().get_consume_attrs_from_message(msg)
        assert attrs == {
            "destination_name": "orders",
            "message_size": 2,
            "messages_count": 1,
        }
