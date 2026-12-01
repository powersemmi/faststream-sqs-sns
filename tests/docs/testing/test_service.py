import pytest

from docs.docs_src.testing.service import bill, broker, handle, ship
from faststream_sqs_sns import SnsTopic
from faststream_sqs_sns.exceptions import SqsServiceError
from faststream_sqs_sns.testing import TestSqsBroker


# --8<-- [start:bill]
@pytest.mark.asyncio()
async def test_bill_publishes_a_shipment() -> None:
    async with TestSqsBroker(broker) as br:
        await br.publish({"id": 1}, SnsTopic("orders"))

        bill.mock.assert_called_once_with({"id": 1})
        ship.mock.assert_called_once_with({"order_id": 1})


# --8<-- [end:bill]


# --8<-- [start:invalid]
@pytest.mark.asyncio()
async def test_a_rejected_publish_raises() -> None:
    async with TestSqsBroker(broker) as br:
        with pytest.raises(SqsServiceError) as error:
            await br.publish({"id": 1}, "orders", delay=1000)

        assert error.value.code == "InvalidParameterValue"


# --8<-- [end:invalid]


# --8<-- [start:undeclared]
@pytest.mark.asyncio()
async def test_a_destination_nobody_declared_is_accepted() -> None:
    async with TestSqsBroker(broker) as br:
        await br.publish({"id": 1}, "nobody-reads-this")
        await br.publish({"id": 1}, SnsTopic("nobody-subscribed"))


# --8<-- [end:undeclared]


@pytest.mark.asyncio()
async def test_the_docstring_example() -> None:
    async with TestSqsBroker(broker) as br:
        await br.publish({"id": 1}, "orders")

        handle.mock.assert_called_once_with({"id": 1})
