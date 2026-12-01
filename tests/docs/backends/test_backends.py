import pytest

from docs.docs_src.backends import aiobotocore, capo, session
from faststream_sqs_sns import AiobotocoreSqsBroker, CapoSqsBroker, SqsBroker
from faststream_sqs_sns.testing import TestSqsBroker


@pytest.mark.asyncio()
@pytest.mark.parametrize("module", (capo, aiobotocore))
async def test_one_handler_runs_on_both_backends(module: object) -> None:
    broker = module.broker  # type: ignore[attr-defined]
    async with TestSqsBroker(broker) as br:
        await br.publish({"id": 1}, "orders")

        module.bill.mock.assert_called_once_with({"id": 1})  # type: ignore[attr-defined]


def test_both_brokers_are_sqs_brokers() -> None:
    assert isinstance(capo.broker, CapoSqsBroker)
    assert isinstance(aiobotocore.broker, AiobotocoreSqsBroker)
    assert isinstance(session.broker, SqsBroker)


def test_the_core_has_no_backend() -> None:
    with pytest.raises(TypeError, match="CapoSqsBroker"):
        SqsBroker()  # type: ignore[abstract]
