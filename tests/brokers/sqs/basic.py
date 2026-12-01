from collections.abc import Generator
from contextlib import AbstractAsyncContextManager, contextmanager
from types import TracebackType
from typing import Any, overload

from typing_extensions import Self, override

from faststream_sqs_sns import (
    AiobotocoreSqsBroker,
    AwsSecurity,
    CapoSqsBroker,
    SqsBroker,
    SqsQueue,
    SqsRouter,
)
from tests.brokers.base.basic import BaseTestcaseConfig
from tests.conftest import LOCALSTACK_ENDPOINT, REGION

BACKENDS = ("capo", "aiobotocore")
_CLASSES: dict[str, type[SqsBroker]] = {
    "capo": CapoSqsBroker,
    "aiobotocore": AiobotocoreSqsBroker,
}
_current = ["capo"]


@contextmanager
def use_backend(name: str) -> Generator[None, None, None]:
    """Build brokers of this backend inside the block."""
    _current[0] = name
    try:
        yield
    finally:
        _current[0] = "capo"


def make_broker(**kwargs: Any) -> SqsBroker:
    """A broker of the current backend, connected to LocalStack."""
    kwargs.setdefault("region", REGION)
    kwargs.setdefault("endpoint_url", LOCALSTACK_ENDPOINT)
    kwargs.setdefault("security", AwsSecurity("test", "test"))
    kwargs.setdefault("graceful_timeout", 5.0)
    return _CLASSES[_current[0]](**kwargs)


class SqsTestcaseConfig(BaseTestcaseConfig[SqsBroker]):
    """Live: the broker talks to LocalStack and declares what a test subscribes to.

    Long polls are short here so a stopping broker is not held by them.
    """

    def get_broker(self, apply_types: bool = False, **kwargs: Any) -> SqsBroker:
        return make_broker(apply_types=apply_types, **kwargs)

    def get_subscriber_params(
        self, queue: str, *args: Any, **kwargs: Any
    ) -> tuple[tuple[Any, ...], dict[str, Any]]:
        return (SqsQueue(queue, declare=True, wait_time=1), *args), kwargs

    def get_router(self, **kwargs: Any) -> SqsRouter:
        return SqsRouter(**kwargs)


class SqsMemoryTestcaseConfig(SqsTestcaseConfig):
    """In-process: the same tests through ``TestSqsBroker``."""

    @overload
    def patch_broker(
        self, brokers: SqsBroker, **kwargs: Any
    ) -> AbstractAsyncContextManager[SqsBroker]: ...

    @overload
    def patch_broker(
        self, *brokers: SqsBroker, **kwargs: Any
    ) -> AbstractAsyncContextManager[tuple[SqsBroker, ...]]: ...

    @override
    def patch_broker(self, *brokers: SqsBroker, **kwargs: Any) -> Any:
        from faststream_sqs_sns.testing import TestSqsBroker  # ruff: ignore[import-outside-top-level]

        return TestSqsBroker(*brokers, **kwargs)


class InProcessBroker:
    """A broker already patched for tests, shaped like a live one.

    Shared cases written for a live broker enter it with ``async with`` and call ``start`` and
    ``publish`` on it; this wrapper enters ``TestSqsBroker`` instead and forwards the rest to
    the broker it wraps.
    """

    def __init__(self, broker: SqsBroker) -> None:
        from faststream_sqs_sns.testing import TestSqsBroker  # ruff: ignore[import-outside-top-level]

        self._broker = broker
        self._test = TestSqsBroker(broker)

    async def __aenter__(self) -> Self:
        await self._test.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self._test.__aexit__(exc_type, exc_val, exc_tb)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._broker, name)


class SqsInProcessTestcaseConfig(SqsMemoryTestcaseConfig):
    """In-process, for shared cases that run a broker without patching it.

    Every broker is built already patched, so such a case never reaches a real service.
    """

    def get_broker(self, apply_types: bool = False, **kwargs: Any) -> Any:
        return InProcessBroker(super().get_broker(apply_types, **kwargs))

    def patch_broker(self, *brokers: Any, **kwargs: Any) -> Any:
        (broker,) = brokers
        return broker
