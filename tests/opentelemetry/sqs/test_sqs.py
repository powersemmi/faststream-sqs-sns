import asyncio
from typing import Any
from unittest.mock import MagicMock

import pytest
from faststream.exceptions import FeatureNotSupportedException
from faststream.opentelemetry.consts import MESSAGING_DESTINATION_PUBLISH_NAME
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.semconv.trace import SpanAttributes

from faststream_sqs_sns import SnsTopic, SqsQueue
from faststream_sqs_sns._transport import ReceivedMessage
from faststream_sqs_sns.message import SqsBatchMessage, SqsBatchRawMessage, SqsRawMessage
from faststream_sqs_sns.opentelemetry import SqsTelemetryMiddleware
from faststream_sqs_sns.opentelemetry.provider import (
    MESSAGING_AWS_SQS_MESSAGE_GROUP_ID,
    SqsTelemetrySettingsProvider,
)
from faststream_sqs_sns.testing import TestSqsBroker
from tests.brokers.sqs.basic import SqsInProcessTestcaseConfig
from tests.opentelemetry.basic import LocalTelemetryTestcase


@pytest.mark.asyncio()
class TestTelemetry(SqsInProcessTestcaseConfig, LocalTelemetryTestcase):
    messaging_system = "aws_sqs"
    include_messages_counters = True
    telemetry_middleware_class = SqsTelemetryMiddleware

    async def test_no_trace_context_create_process_span(
        self,
        queue: str,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
        event: asyncio.Event,
    ) -> None:
        # Each in-process test broker has its own queues, so a plain broker's publish would
        # never reach the traced one. Both join one test broker here.
        traced = self.get_broker(
            middlewares=(
                self.telemetry_middleware_class(tracer_provider=tracer_provider),
            )
        )
        plain = self.get_broker()
        args, kwargs = self.get_subscriber_params(queue)

        @traced.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(m: Any) -> None:
            event.set()

        async with TestSqsBroker(traced._broker, plain._broker):
            await plain.publish("start", queue)
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        create, process = self.get_spans(trace_exporter)
        parent_span_id = create.context.span_id
        self.assert_span(create, "create", queue, "start")
        self.assert_span(process, "process", queue, "start", parent_span_id)

    async def test_publish_batch_counts_messages(
        self,
        queue: str,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker = self.get_broker(middlewares=(mid,))
        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(m: Any) -> None:
            event.set()

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish_batch("a", "b", "c", destination=queue)
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        publish = next(
            s for s in self.get_spans(trace_exporter) if s.name == f"{queue} publish"
        )
        attrs = publish.attributes or {}
        assert attrs[SpanAttributes.MESSAGING_BATCH_MESSAGE_COUNT] == 3
        assert attrs[SpanAttributes.MESSAGING_DESTINATION_NAME] == queue

    async def test_batch_subscriber_span(
        self,
        queue: str,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
        event: asyncio.Event,
    ) -> None:
        # The in-process broker hands a batch handler one message per receive, so the count
        # is 1 here; the counts of larger receives are checked on the provider below.
        mid = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker = self.get_broker(middlewares=(mid,))
        args, kwargs = self.get_subscriber_params(queue, batch=True)

        @broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(m: list[str]) -> None:
            event.set()

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish_batch("a", destination=queue)
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        process = next(
            s for s in self.get_spans(trace_exporter) if s.name == f"{queue} process"
        )
        attrs = process.attributes or {}
        assert attrs[SpanAttributes.MESSAGING_BATCH_MESSAGE_COUNT] == 1
        assert attrs[MESSAGING_DESTINATION_PUBLISH_NAME] == queue
        assert attrs[SpanAttributes.MESSAGING_SYSTEM] == "aws_sqs"

    async def test_fifo_group_attribute(
        self,
        queue: str,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
        event: asyncio.Event,
    ) -> None:
        fifo = f"{queue}.fifo"
        mid = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker = self.get_broker(middlewares=(mid,))

        @broker.subscriber(SqsQueue(fifo, declare=True, wait_time=1))  # type: ignore[untyped-decorator]
        async def handler(m: Any) -> None:
            event.set()

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish("a", fifo, message_group_id="g1", deduplication_id="d1")
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        by_name = {s.name: s for s in self.get_spans(trace_exporter)}
        assert (by_name[f"{fifo} publish"].attributes or {})[
            MESSAGING_AWS_SQS_MESSAGE_GROUP_ID
        ] == "g1"
        assert (by_name[f"{fifo} process"].attributes or {})[
            MESSAGING_AWS_SQS_MESSAGE_GROUP_ID
        ] == "g1"

    async def test_no_group_attribute_on_standard_queue(
        self,
        queue: str,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
        event: asyncio.Event,
    ) -> None:
        mid = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker = self.get_broker(middlewares=(mid,))
        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)  # type: ignore[untyped-decorator]
        async def handler(m: Any) -> None:
            event.set()

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish("a", queue)
            await asyncio.wait_for(event.wait(), timeout=self.timeout)

        for span in self.get_spans(trace_exporter):
            assert MESSAGING_AWS_SQS_MESSAGE_GROUP_ID not in (span.attributes or {})

    async def test_topic_publish_is_named_by_topic(
        self,
        tracer_provider: TracerProvider,
        trace_exporter: InMemorySpanExporter,
    ) -> None:
        mid = self.telemetry_middleware_class(tracer_provider=tracer_provider)
        broker = self.get_broker(middlewares=(mid,))
        arn = "arn:aws:sns:us-east-1:000000000000:orders-topic"

        async with self.patch_broker(broker) as br:
            await br.start()
            await br.publish("a", SnsTopic(arn))

        (publish,) = (
            s for s in self.get_spans(trace_exporter) if s.name.endswith(" publish")
        )
        assert publish.name == "orders-topic publish"
        assert (publish.attributes or {})[
            SpanAttributes.MESSAGING_DESTINATION_NAME
        ] == "orders-topic"

    async def test_request_is_not_supported(self, queue: str) -> None:
        broker = self.get_broker(middlewares=(self.telemetry_middleware_class(),))
        async with self.patch_broker(broker) as br:
            await br.start()
            with pytest.raises(FeatureNotSupportedException):
                await br.request("", queue)


def received(message_id: str, group_id: str | None = None) -> ReceivedMessage:
    return ReceivedMessage(
        message_id=message_id,
        receipt_handle=f"rh-{message_id}",
        body="x",
        attributes={},
        receive_count=1,
        group_id=group_id,
        sent_timestamp_ms=0,
    )


def batch_message(*group_ids: str | None) -> SqsBatchMessage:
    raws = [
        SqsRawMessage(received(f"id{n}", g), "orders", "", MagicMock())
        for n, g in enumerate(group_ids)
    ]
    return SqsBatchMessage(
        raw_message=SqsBatchRawMessage(raws, "orders"),
        body=b"[x]",
        message_id="id0",
        correlation_id="corr",
    )


class TestSettingsProvider:
    def test_batch_consume_attributes(self) -> None:
        attrs = SqsTelemetrySettingsProvider().get_consume_attrs_from_message(
            batch_message(None, None, None)
        )
        assert attrs[SpanAttributes.MESSAGING_BATCH_MESSAGE_COUNT] == 3
        assert attrs[SpanAttributes.MESSAGING_SYSTEM] == "aws_sqs"
        assert attrs[MESSAGING_DESTINATION_PUBLISH_NAME] == "orders"
        assert MESSAGING_AWS_SQS_MESSAGE_GROUP_ID not in attrs

    def test_batch_of_one_group_names_it(self) -> None:
        attrs = SqsTelemetrySettingsProvider().get_consume_attrs_from_message(
            batch_message("g", "g")
        )
        assert attrs[MESSAGING_AWS_SQS_MESSAGE_GROUP_ID] == "g"

    def test_batch_of_several_groups_names_none(self) -> None:
        attrs = SqsTelemetrySettingsProvider().get_consume_attrs_from_message(
            batch_message("g1", "g2")
        )
        assert MESSAGING_AWS_SQS_MESSAGE_GROUP_ID not in attrs

    def test_consume_destination_is_the_queue(self) -> None:
        provider = SqsTelemetrySettingsProvider()
        assert provider.get_consume_destination_name(batch_message(None)) == "orders"
