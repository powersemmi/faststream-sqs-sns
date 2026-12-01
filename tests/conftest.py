import asyncio
import os
from collections.abc import Generator
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

# LocalStack's endpoint for live tests. It is read from its own variable, not from
# `AWS_ENDPOINT_URL`, which both backends read on their own: a broker that forgot to pass
# its endpoint would still reach LocalStack and the test would prove nothing.
LOCALSTACK_ENDPOINT = os.environ.get("LOCALSTACK_ENDPOINT", "http://localhost:4566")
REGION = "us-east-1"
ACCOUNT_ID = "000000000000"


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "flaky: retry a test that depends on timing")


@pytest.fixture()
def queue() -> str:
    # SQS queue names take letters, digits, `-` and `_`.
    return f"q-{uuid4().hex}"


@pytest.fixture()
def event() -> asyncio.Event:
    return asyncio.Event()


@pytest.fixture()
def event2() -> asyncio.Event:
    return asyncio.Event()


@pytest.fixture()
def event3() -> asyncio.Event:
    return asyncio.Event()


@pytest.fixture()
def mock() -> Generator[MagicMock, Any, None]:
    """Should be generator to share mock between tests."""
    m = MagicMock()
    yield m
    m.reset_mock()


@pytest.fixture()
def mock2() -> Generator[MagicMock, Any, None]:
    """Should be generator to share mock between tests."""
    m = MagicMock()
    yield m
    m.reset_mock()
