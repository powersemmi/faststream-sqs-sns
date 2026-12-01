"""Poll loops of a started subscriber, over the in-memory transport of ``TestSqsBroker``."""

import asyncio
import time
from typing import Any

import pytest
from faststream.exceptions import StopConsume

from faststream_sqs_sns import CapoSqsBroker, FlowControl, SqsQueue
from faststream_sqs_sns.exceptions import QueueNotFoundError, ThrottledError
from faststream_sqs_sns.testing import TestSqsBroker

pytestmark = pytest.mark.asyncio

SLOW = "slow down"


def broker(**kwargs: Any) -> CapoSqsBroker:
    return CapoSqsBroker(region="us-east-1", graceful_timeout=5.0, **kwargs)


def logged(br: Any) -> str:
    """What the broker logged under the test broker, which swaps its logger for a mock."""
    return str(br.config.logger.logger.logger.mock_calls)


async def wait_for(predicate: Any, timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline
        await asyncio.sleep(0.01)


async def test_polls_deliver_backlog(queue: str) -> None:
    br = broker()
    got: list[str] = []
    sub = br.subscriber(SqsQueue(queue, wait_time=1), flow_control=FlowControl(polls=2))

    @sub
    async def h(m: str) -> None:
        got.append(m)

    async with TestSqsBroker(br) as tb:
        transport = tb.config.broker_config.transport
        (message,) = await tb.config.producer.build_messages(
            _cmd("a", queue), SqsQueue(queue)
        )
        await transport.send_message(await transport.get_queue_url(queue), message)
        await sub.start()
        await wait_for(lambda: got == ["a"])
        await sub.stop()


def _cmd(body: str, queue: str) -> Any:
    from faststream.response.publish_type import PublishType  # ruff: ignore[import-outside-top-level]

    from faststream_sqs_sns.response import SqsPublishCommand  # ruff: ignore[import-outside-top-level]

    return SqsPublishCommand(body, destination=queue, _publish_type=PublishType.PUBLISH)


async def test_stop_consume_inside_a_poll_does_not_wait_for_itself(queue: str) -> None:
    br = broker()
    sub = br.subscriber(SqsQueue(queue, wait_time=1))

    @sub
    async def h(m: str) -> None:
        raise StopConsume

    async with TestSqsBroker(br) as tb:
        transport = tb.config.broker_config.transport
        url = await transport.get_queue_url(queue)
        (message,) = await tb.config.producer.build_messages(
            _cmd("x", queue), SqsQueue(queue)
        )
        await sub.start()
        start = time.monotonic()
        await transport.send_message(url, message)
        await wait_for(lambda: not sub.running)
        # the graceful timeout is 5 s; waiting on its own task would take all of it
        assert time.monotonic() - start < 2


async def test_retryable_error_is_retried(
    queue: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    br = broker()
    got: list[str] = []
    sub = br.subscriber(SqsQueue(queue, wait_time=1))

    @sub
    async def h(m: str) -> None:
        got.append(m)

    async with TestSqsBroker(br) as tb:
        transport = tb.config.broker_config.transport
        real = transport.receive_message
        calls = 0

        async def flaky(*args: Any, **kwargs: Any) -> Any:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise ThrottledError(SLOW)
            return await real(*args, **kwargs)

        monkeypatch.setattr(transport, "receive_message", flaky)
        (message,) = await tb.config.producer.build_messages(
            _cmd("x", queue), SqsQueue(queue)
        )
        await transport.send_message(await transport.get_queue_url(queue), message)
        await sub.start()
        await wait_for(lambda: got == ["x"])
        await sub.stop()
        assert "retrying" in logged(tb)


@pytest.mark.parametrize(
    "error", (QueueNotFoundError("gone"), RuntimeError("bug")), ids=("service", "bug")
)
async def test_fatal_error_stops_the_poll(
    queue: str,
    error: Exception,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    br = broker()
    sub = br.subscriber(SqsQueue(queue, wait_time=1))

    @sub
    async def h(m: str) -> None: ...

    async with TestSqsBroker(br) as tb:
        transport = tb.config.broker_config.transport

        async def broken(*args: Any, **kwargs: Any) -> Any:
            raise error

        monkeypatch.setattr(transport, "receive_message", broken)
        await sub.start()
        await wait_for(lambda: not sub._polls)
        await sub.stop()
        assert "stopped" in logged(tb)
