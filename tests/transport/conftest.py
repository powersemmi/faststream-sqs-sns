from collections.abc import AsyncIterator, Callable
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

from faststream_sqs_sns._transport import AwsCredentials, ConnectionSettings, Transport
from tests.conftest import LOCALSTACK_ENDPOINT, REGION

BACKENDS = ("capo", "aiobotocore")

TransportFactory = Callable[..., Transport]


def make_transport(
    backend: str, settings: ConnectionSettings, **kwargs: Any
) -> Transport:
    if backend == "capo":
        from faststream_sqs_sns._transport.capo import (  # ruff: ignore[import-outside-top-level]
            CapoTransport,
        )

        return CapoTransport(settings, **kwargs)
    from faststream_sqs_sns._transport.aiobotocore import (  # ruff: ignore[import-outside-top-level]
        AiobotocoreTransport,
    )

    return AiobotocoreTransport(settings, **kwargs)


def live_settings(**overrides: Any) -> ConnectionSettings:
    values: dict[str, Any] = {
        "region": REGION,
        "endpoint_url": LOCALSTACK_ENDPOINT,
        "credentials": AwsCredentials("test", "test"),
        "connect_timeout": 2.0,
        "read_timeout": 30.0,
        "max_connections": 10,
    }
    values.update(overrides)
    return ConnectionSettings(**values)


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    name: str = request.param
    return name


@pytest_asyncio.fixture()
async def transport(backend: str) -> AsyncIterator[Transport]:
    t = make_transport(backend, live_settings())
    await t.open()
    try:
        yield t
    finally:
        await t.close()


@pytest.fixture()
def name() -> str:
    return f"c-{uuid4().hex}"
