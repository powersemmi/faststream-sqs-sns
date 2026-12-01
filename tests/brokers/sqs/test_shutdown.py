"""Shutdown time of a real broker over the in-memory transport.

The broker is not patched by ``TestSqsBroker``: it starts and stops for real, with its
transport swapped for the in-memory one, so no network is used.
"""

import asyncio
import time
from typing import Any

import pytest
from faststream.response.publish_type import PublishType

from faststream_sqs_sns import CapoSqsBroker, FlowControl, SqsQueue
from faststream_sqs_sns.response import SqsPublishCommand
from faststream_sqs_sns.testing import InMemoryService, InMemoryTransport

pytestmark = pytest.mark.asyncio

GRACEFUL = 1.0
# Cancelling what is left and flushing settlements to the in-memory transport.
FLUSH_MARGIN = 0.5


class Blocking(InMemoryTransport):
    """Serves the backlog once per queue, then holds every receive as a long poll does."""

    def __init__(self) -> None:
        super().__init__(InMemoryService())
        self.served: set[str] = set()

    async def receive_message(
        self,
        url: str,
        *,
        max_messages: int,
        wait_time: int,
        visibility_timeout: int | None = None,
    ) -> list[Any]:
        if url not in self.served:
            self.served.add(url)
            return await super().receive_message(
                url, max_messages=max_messages, wait_time=wait_time
            )
        await asyncio.sleep(3600)
        return []


def live_broker(transport: InMemoryTransport, **kwargs: Any) -> CapoSqsBroker:
    broker = CapoSqsBroker(region="us-east-1", **kwargs)
    broker._make_transport = lambda settings: transport  # type: ignore[method-assign]
    return broker


async def send(broker: CapoSqsBroker, queue: str, *bodies: str) -> None:
    transport = broker.config.broker_config.transport
    url = await transport.get_queue_url(queue)
    for body in bodies:
        cmd = SqsPublishCommand(
            body, destination=queue, _publish_type=PublishType.PUBLISH
        )
        producer = broker.config.broker_config.producer
        (message,) = await producer.build_messages(cmd, SqsQueue(queue))
        await transport.send_message(url, message)


async def test_stop_is_bounded_by_one_graceful_timeout(queue: str) -> None:
    transport = Blocking()
    broker = live_broker(transport, graceful_timeout=GRACEFUL)
    started = asyncio.Event()
    handlers = 0

    # one subscriber handles in its poll loop, the other in worker tasks
    for name, workers in ((queue + "-a", 1), (queue + "-b", 2)):

        @broker.subscriber(
            SqsQueue(name, wait_time=20),
            flow_control=FlowControl(polls=2),
            max_workers=workers,
        )
        async def h(m: str) -> None:
            nonlocal handlers
            handlers += 1
            if handlers == 2:
                started.set()
            # longer than the graceful timeout
            await asyncio.sleep(3600)

    await broker.connect()
    await send(broker, queue + "-a", "x")
    await send(broker, queue + "-b", "x")
    await broker.start()
    await asyncio.wait_for(started.wait(), 3)

    # Every subscriber has a handler running and a receive in flight, both past the
    # graceful timeout: one deadline covers them all.
    start = time.monotonic()
    await broker.stop()
    elapsed = time.monotonic() - start

    assert GRACEFUL <= elapsed < GRACEFUL + FLUSH_MARGIN
