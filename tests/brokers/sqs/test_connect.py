"""Connection life cycle and start-up checks of a broker connected to LocalStack."""

import pytest
from faststream.exceptions import IncorrectState, SetupError

from faststream_sqs_sns import SqsQueue

from .basic import make_broker
from .test_live import open_raw

pytestmark = [pytest.mark.aws, pytest.mark.asyncio]


async def test_ping_is_false_before_connect_and_true_after() -> None:
    broker = make_broker()
    assert await broker.ping() is False

    await broker.connect()
    try:
        assert await broker.ping() is True
    finally:
        await broker.stop()
    assert await broker.ping() is False


async def test_publish_after_stop_raises_incorrect_state(queue: str) -> None:
    broker = make_broker()
    await broker.connect()
    await broker.declare_queue(queue)
    await broker.publish("ok", queue)
    await broker.stop()

    with pytest.raises(IncorrectState):
        await broker.publish("late", queue)


async def test_read_timeout_below_wait_time_plus_five_fails_start(queue: str) -> None:
    broker = make_broker(read_timeout=24.0)
    broker.subscriber(SqsQueue(queue, declare=True, wait_time=20))

    try:
        with pytest.raises(SetupError, match="read_timeout"):
            await broker.start()
    finally:
        await broker.stop()


async def test_read_timeout_of_wait_time_plus_five_starts(queue: str) -> None:
    # the boundary: 5 s over the long poll is enough
    broker = make_broker(read_timeout=6.0)
    broker.subscriber(SqsQueue(queue, declare=True, wait_time=1))

    await broker.start()
    await broker.stop()


async def test_declared_visibility_below_five_seconds_fails_start(queue: str) -> None:
    broker = make_broker()
    broker.subscriber(SqsQueue(queue, declare=True, wait_time=1, visibility_timeout=4))

    try:
        with pytest.raises(SetupError, match="visibility"):
            await broker.start()
    finally:
        await broker.stop()


async def test_existing_queue_with_short_visibility_fails_start(
    queue: str, backend: str
) -> None:
    # the subscriber reads the queue's own visibility when it declares none
    async with open_raw(backend) as raw:
        await raw.create_queue(queue, {"VisibilityTimeout": "3"})

    broker = make_broker()
    broker.subscriber(SqsQueue(queue, wait_time=1))
    try:
        with pytest.raises(SetupError, match="visibility"):
            await broker.start()
    finally:
        await broker.stop()
