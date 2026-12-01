import pytest

from docs.docs_src.getting_started import aiobotocore
from docs.docs_src.getting_started.service import Order, bill, broker
from faststream_sqs_sns.testing import TestSqsBroker


@pytest.mark.asyncio()
async def test_service() -> None:
    # --8<-- [start:test]
    async with TestSqsBroker(broker) as br:
        await br.publish(Order(id=1, amount=9.5), "orders")

        bill.mock.assert_called_once_with({"id": 1, "amount": 9.5})
    # --8<-- [end:test]


@pytest.mark.asyncio()
async def test_aiobotocore_service() -> None:
    async with TestSqsBroker(aiobotocore.broker) as br:
        await br.publish({"id": 1}, "orders")

        aiobotocore.bill.mock.assert_called_once_with({"id": 1})
