import logging

import pytest

from docs.docs_src.fifo import deduplication, service
from faststream_sqs_sns.exceptions import SqsServiceError
from faststream_sqs_sns.testing import TestSqsBroker


@pytest.mark.asyncio()
async def test_groups(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)
    async with TestSqsBroker(service.broker):
        await service.send()

    assert [m for m in caplog.messages if m.startswith("customer")] == [
        "customer-42 {'id': 1}",
        "customer-43 {'id': 2}",
    ]


@pytest.mark.asyncio()
async def test_a_group_id_is_required() -> None:
    # --8<-- [start:group]
    async with TestSqsBroker(service.broker) as br:
        with pytest.raises(SqsServiceError) as error:
            await br.publish({"id": 1}, service.orders)
        assert error.value.code == "MissingParameter"
    # --8<-- [end:group]


@pytest.mark.asyncio()
async def test_a_deduplication_id_is_required_without_content_deduplication() -> None:
    async with TestSqsBroker(deduplication.broker) as br:
        with pytest.raises(SqsServiceError):
            await br.publish({"id": 1}, "payments.fifo", message_group_id="g")

        await deduplication.send()

        deduplication.handle.mock.assert_called_once_with({"id": 1})
