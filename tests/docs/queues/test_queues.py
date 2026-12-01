import pytest

from docs.docs_src.queues import names, topics
from faststream_sqs_sns import SnsTopic, SqsQueue
from faststream_sqs_sns.testing import TestSqsBroker


@pytest.mark.asyncio()
async def test_a_queue_by_name_url_arn_or_schema() -> None:
    async with TestSqsBroker(names.broker) as br:
        await br.publish({"id": 1}, "orders")
        await br.publish({"id": 2}, "payments")
        await br.publish({"id": 3}, "invoices")
        await br.publish({"id": 4}, "audit")

        names.by_name.mock.assert_called_once_with({"id": 1})
        names.by_url.mock.assert_called_once_with({"id": 2})
        names.by_arn.mock.assert_called_once_with({"id": 3})
        names.by_schema.mock.assert_called_once_with({"id": 4})


@pytest.mark.asyncio()
async def test_a_topic_by_name_or_arn() -> None:
    async with TestSqsBroker(topics.broker):
        await topics.publish_events()

        assert topics.audit.mock.call_count == 3


def test_the_queue_schema_reads_its_name() -> None:
    queue = SqsQueue("audit", wait_time=10, max_messages=5, visibility_timeout=60)
    assert queue.queue_name == "audit"
    assert queue.wait_time == 10
    assert SnsTopic("events").topic_name == "events"
