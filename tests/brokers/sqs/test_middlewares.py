import pytest

from tests.brokers.base.middlewares import (
    ExceptionMiddlewareTestcase,
    MiddlewareTestcase,
    MiddlewaresOrderTestcase,
)

from .basic import SqsMemoryTestcaseConfig


@pytest.mark.asyncio()
class TestMiddlewaresOrder(SqsMemoryTestcaseConfig, MiddlewaresOrderTestcase):
    pass


@pytest.mark.asyncio()
class TestMiddlewares(SqsMemoryTestcaseConfig, MiddlewareTestcase):
    pass


@pytest.mark.asyncio()
class TestExceptionMiddlewares(SqsMemoryTestcaseConfig, ExceptionMiddlewareTestcase):
    pass
