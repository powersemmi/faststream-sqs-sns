import pytest

import faststream_sqs_sns
from faststream_sqs_sns import CapoSqsBroker


def test_unknown_name_raises_attribute_error() -> None:
    with pytest.raises(AttributeError, match="Nope"):
        _ = faststream_sqs_sns.Nope


def test_unknown_fastapi_name_raises_attribute_error() -> None:
    from faststream_sqs_sns import fastapi  # ruff: ignore[import-outside-top-level]

    with pytest.raises(AttributeError, match="Nope"):
        _ = fastapi.Nope


@pytest.mark.asyncio()
async def test_ping_before_connect_is_false() -> None:
    assert await CapoSqsBroker(region="us-east-1").ping() is False


def test_specification_url() -> None:
    assert CapoSqsBroker().specification.url == ["https://sqs.amazonaws.com"]
    assert CapoSqsBroker(region="eu-west-1").specification.url == [
        "https://sqs.eu-west-1.amazonaws.com"
    ]
    assert CapoSqsBroker(endpoint_url="http://localhost:4566").specification.url == [
        "http://localhost:4566"
    ]
