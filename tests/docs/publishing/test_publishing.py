import logging

import pytest

from docs.docs_src.publishing import attributes, batch, bodies, delay, publish
from faststream_sqs_sns import SqsQueue
from faststream_sqs_sns.exceptions import BatchFailure, BatchPublishError, SqsServiceError
from faststream_sqs_sns.testing import TestSqsBroker


@pytest.mark.asyncio()
async def test_publish() -> None:
    async with TestSqsBroker(publish.broker):
        message_id = await publish.send()

        assert message_id
        assert publish.handle.mock.call_count == 2


@pytest.mark.asyncio()
async def test_attributes(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)
    async with TestSqsBroker(attributes.broker):
        await attributes.send()

    assert "order 1: eu 2 b'\\x01\\x02'" in caplog.messages


@pytest.mark.asyncio()
async def test_an_unsupported_header_type_raises() -> None:
    async with TestSqsBroker(attributes.broker) as br:
        with pytest.raises(TypeError, match="bool"):
            await br.publish({"id": 1}, "orders", headers={"urgent": True})


@pytest.mark.asyncio()
async def test_attribute_budget_includes_metadata() -> None:
    # --8<-- [start:budget]
    async with TestSqsBroker(attributes.broker) as br:
        # eight headers, `correlation_id` and `content-type`: ten attributes
        await br.publish({"id": 1}, "orders", headers={f"h{i}": "v" for i in range(8)})

        with pytest.raises(SqsServiceError) as error:
            await br.publish(
                {"id": 1}, "orders", headers={f"h{i}": "v" for i in range(9)}
            )
        assert error.value.code == "InvalidParameterValue"
    # --8<-- [end:budget]


@pytest.mark.asyncio()
async def test_bodies(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)
    async with TestSqsBroker(bodies.broker):
        await bodies.send()

    assert [m for m in caplog.messages if "bytes" in m] == ["3 bytes", "0 bytes"]


@pytest.mark.asyncio()
async def test_batch() -> None:
    async with TestSqsBroker(batch.broker):
        ids = await batch.send_all([{"id": 1}, {"id": 2}, {"id": 3}])

        assert len(ids) == 3
        assert batch.handle.mock.call_count == 3


@pytest.mark.asyncio()
async def test_a_partial_batch_reports_each_failure(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def publish_batch(*messages: object, **kwargs: object) -> list[str]:
        raise BatchPublishError(
            ["a", None], [BatchFailure("1", "Throttled", "slow down")]
        )

    monkeypatch.setattr(batch.broker, "publish_batch", publish_batch)

    assert await batch.send_all([{"id": 1}, {"id": 2}]) == ["a", None]
    assert "message 1 failed: Throttled slow down" in caplog.messages


@pytest.mark.asyncio()
async def test_delay_on_a_standard_queue() -> None:
    async with TestSqsBroker(delay.broker) as br:
        await delay.schedule()

        delay.remind.mock.assert_called_once_with({"text": "pay the bill"})

        with pytest.raises(SqsServiceError):
            await br.publish({"text": "late"}, "reminders", delay=901)


@pytest.mark.asyncio()
async def test_delay_is_refused_on_a_fifo_queue() -> None:
    # --8<-- [start:fifo_delay]
    async with TestSqsBroker(delay.broker) as br:
        queue = SqsQueue("reminders.fifo")
        with pytest.raises(SqsServiceError):
            await br.publish(
                {"text": "x"}, queue, message_group_id="g", deduplication_id="d", delay=5
            )
    # --8<-- [end:fifo_delay]
