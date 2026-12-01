import pytest
from faststream.exceptions import SetupError

from docs.docs_src.resources import declare, manual
from faststream_sqs_sns import RedrivePolicy, SnsTopic, SqsQueue
from faststream_sqs_sns.testing import TestSqsBroker


@pytest.mark.asyncio()
async def test_declared_resources() -> None:
    async with TestSqsBroker(declare.broker) as br:
        await br.publish({"kind": "created"}, declare.events)

        declare.handle.mock.assert_called_once_with({"kind": "created"})


def test_declaration_attributes() -> None:
    attributes = declare.audit.declare_attributes("arn:aws:sqs:eu-central-1:1:audit-dlq")

    assert attributes["VisibilityTimeout"] == "60"
    assert attributes["MessageRetentionPeriod"] == "86400"
    assert '"maxReceiveCount":5' in attributes["RedrivePolicy"].replace(" ", "")


@pytest.mark.asyncio()
async def test_declare_by_hand() -> None:
    async with TestSqsBroker(manual.broker):
        assert (await manual.broker.declare_queue("audit")).endswith("/audit")
        assert (await manual.broker.declare_topic("events")).endswith(":events")


def test_schemas_reject_values_aws_rejects() -> None:
    with pytest.raises(SetupError):
        RedrivePolicy("dlq", max_receive_count=0)
    with pytest.raises(SetupError):
        SqsQueue("orders", wait_time=21)
    with pytest.raises(SetupError):
        SqsQueue("orders", fifo=True)
    with pytest.raises(SetupError):
        SnsTopic("events.fifo", fifo=False)
