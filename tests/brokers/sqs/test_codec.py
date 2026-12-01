import pytest

from tests.brokers.base.codec import CodecTestcase

from .basic import SqsMemoryTestcaseConfig


@pytest.mark.asyncio()
class TestCodec(SqsMemoryTestcaseConfig, CodecTestcase):
    pass
