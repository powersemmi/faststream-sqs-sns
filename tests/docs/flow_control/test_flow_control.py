import pytest
from faststream.exceptions import SetupError

from docs.docs_src.flow_control.flow_control import bill, broker
from faststream_sqs_sns import FlowControl
from faststream_sqs_sns.testing import TestSqsBroker


@pytest.mark.asyncio()
async def test_flow_control() -> None:
    async with TestSqsBroker(broker) as br:
        await br.publish({"id": 1}, "orders")

        bill.mock.assert_called_once_with({"id": 1})


def test_max_hold_is_capped_below_twelve_hours() -> None:
    assert FlowControl(max_hold=10**6).max_hold == pytest.approx(43140.0)


def test_flow_control_rejects_nonsense() -> None:
    with pytest.raises(SetupError):
        FlowControl(polls=0)
    with pytest.raises(SetupError):
        FlowControl(max_in_flight=0)
