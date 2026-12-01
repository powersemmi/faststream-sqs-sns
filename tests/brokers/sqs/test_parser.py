import pytest

from tests.brokers.base.parser import CustomParserTestcase

from .basic import SqsMemoryTestcaseConfig


@pytest.mark.asyncio()
class TestCustomParser(SqsMemoryTestcaseConfig, CustomParserTestcase):
    pass
