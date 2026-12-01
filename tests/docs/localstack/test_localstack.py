import pytest

from docs.docs_src.localstack import credentials, service
from faststream_sqs_sns import AwsSecurity, CapoSqsBroker, SnsTopic
from faststream_sqs_sns.testing import TestSqsBroker


@pytest.mark.asyncio()
async def test_service() -> None:
    async with TestSqsBroker(service.broker) as br:
        await br.publish({"id": 1}, SnsTopic("orders"))

        service.bill.mock.assert_called_once_with({"id": 1})


def test_endpoint_is_the_localstack_one() -> None:
    assert service.broker.settings.endpoint_url == "http://localhost:4566"


def test_credentials() -> None:
    assert credentials.default_chain().settings.credentials is None
    keys = credentials.from_keys("AKIA", "secret", "token")
    assert keys.settings.credentials is not None
    assert keys.settings.credentials.access_key_id == "AKIA"


def test_the_secret_stays_out_of_the_repr() -> None:
    assert "secret" not in repr(AwsSecurity("AKIA", "secret"))


def from_keys() -> CapoSqsBroker:
    security = AwsSecurity("AKIA...", "secret", session_token="token")
    return CapoSqsBroker(region="eu-west-1", security=security)


def test_the_docstring_example() -> None:
    credentials_ = from_keys().settings.credentials
    assert credentials_ is not None
    assert credentials_.session_token == "token"
