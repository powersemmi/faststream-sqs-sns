import pytest

from docs.docs_src.fastapi import aiobotocore
from docs.docs_src.fastapi.app import bill, router
from faststream_sqs_sns.testing import TestSqsBroker


@pytest.mark.asyncio()
async def test_router() -> None:
    # --8<-- [start:test]
    async with TestSqsBroker(router.broker) as br:
        await br.publish({"id": 1}, "orders-billing")

        bill.mock.assert_called_once_with({"id": 1})
    # --8<-- [end:test]


@pytest.mark.asyncio()
async def test_aiobotocore_router() -> None:
    async with TestSqsBroker(aiobotocore.router.broker) as br:
        await br.publish({"id": 1}, "orders-billing")

        aiobotocore.bill.mock.assert_called_once_with({"id": 1})
