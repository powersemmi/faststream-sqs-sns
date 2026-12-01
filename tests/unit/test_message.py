from datetime import datetime, timezone

import pytest

from faststream_sqs_sns._transport import ReceivedMessage
from faststream_sqs_sns.message import (
    SqsBatchMessage,
    SqsBatchRawMessage,
    SqsMessage,
    SqsRawMessage,
)
from faststream_sqs_sns.parser import SqsBatchParser, SqsParser
from faststream_sqs_sns.testing import _NOOP_ACKER

pytestmark = pytest.mark.asyncio


def raw(message_id: str, group: str | None = None) -> SqsRawMessage:
    received = ReceivedMessage(
        message_id, "r" + message_id, "body", {}, 2, group, 1_700_000_000_000
    )
    return SqsRawMessage(received, "q", "url", _NOOP_ACKER)


async def test_message_fields() -> None:
    msg = await SqsParser().parse_message(raw("1", "g"))
    assert isinstance(msg, SqsMessage)
    assert msg.receive_count == 2
    assert msg.message_group_id == "g"
    assert msg.queue == "q"
    assert msg.sent_timestamp == datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc)
    # without a correlation id the message id stands in, as upstream parsers do
    assert msg.correlation_id == "1"


@pytest.mark.parametrize("outcome", ("ack", "nack", "reject"))
async def test_batch_settles_every_message(outcome: str) -> None:
    messages = [raw("1"), raw("2", "g")]
    batch = await SqsBatchParser().parse_batch(SqsBatchRawMessage(messages, "q"))
    assert isinstance(batch, SqsBatchMessage)
    assert batch.receive_counts == [2, 2]
    assert batch.message_group_ids == [None, "g"]
    assert batch.queue == "q"
    assert await SqsBatchParser().decode_batch(batch) == [b"body", b"body"]

    await getattr(batch, outcome)()
    await batch.ack()  # settled once: a later call does nothing

    assert [m.outcome for m in messages] == [outcome, outcome]


async def test_empty_batch() -> None:
    batch = await SqsBatchParser().parse_batch(SqsBatchRawMessage([], "q"))
    assert batch.body == []
