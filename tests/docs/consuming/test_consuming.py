import json
import logging

import pytest

from docs.docs_src.consuming import batch, envelope, get_one, handler, iterate, manual_ack
from faststream_sqs_sns.testing import TestSqsBroker


@pytest.mark.asyncio()
async def test_handler() -> None:
    async with TestSqsBroker(handler.broker) as br:
        await br.publish({"id": 1}, "orders")

        handler.bill.mock.assert_called_once_with({"id": 1})


@pytest.mark.asyncio()
@pytest.mark.parametrize("amount", (-1, 0, 5))
async def test_manual_ack(amount: int) -> None:
    async with TestSqsBroker(manual_ack.broker) as br:
        await br.publish({"amount": amount}, "orders")

        manual_ack.bill.mock.assert_called_once_with({"amount": amount})


@pytest.mark.asyncio()
async def test_batch() -> None:
    async with TestSqsBroker(batch.broker) as br:
        await br.publish_batch({"id": 1}, {"id": 2}, destination="orders")

        batch.bill.mock.assert_called_once_with([{"id": 1}, {"id": 2}])


@pytest.mark.asyncio()
async def test_get_one() -> None:
    async with TestSqsBroker(get_one.broker) as br:
        assert await get_one.read_one() is None

        await br.publish({"id": 1}, "orders")

        assert await get_one.read_one() == {"id": 1}


@pytest.mark.asyncio()
async def test_iterate() -> None:
    async with TestSqsBroker(iterate.broker) as br:
        for i in range(3):
            await br.publish({"id": i}, "orders")

        assert await iterate.read_all() == [{"id": 0}, {"id": 1}, {"id": 2}]


@pytest.mark.asyncio()
async def test_the_parser_unwraps_the_sns_envelope(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    # --8<-- [start:envelope]
    notification = {
        "Type": "Notification",
        "Message": json.dumps({"kind": "created"}),
        "MessageAttributes": {"origin": {"Type": "String", "Value": "shop"}},
    }
    async with TestSqsBroker(envelope.broker) as br:
        await br.publish(notification, "audit")

        envelope.audit.mock.assert_called_once_with({"kind": "created"})
    # --8<-- [end:envelope]
    assert "{'kind': 'created'} shop" in caplog.messages


@pytest.mark.asyncio()
async def test_a_plain_body_passes_through_the_parser() -> None:
    async with TestSqsBroker(envelope.broker) as br:
        await br.publish({"kind": "created"}, "audit")

        envelope.audit.mock.assert_called_once_with({"kind": "created"})
