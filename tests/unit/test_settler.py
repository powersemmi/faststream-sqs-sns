import asyncio
import logging
import time
from collections.abc import Sequence
from typing import Any

import pytest
from faststream.exceptions import IncorrectState, SetupError

from faststream_sqs_sns._transport import BatchResult, ReceivedMessage, SettleEntry
from faststream_sqs_sns.exceptions import BatchFailure, ThrottledError
from faststream_sqs_sns.message import SqsRawMessage
from faststream_sqs_sns.subscriber.settler import MAX_HOLD, FlowControl, Settler, Slots

pytestmark = pytest.mark.asyncio


class FakeTransport:
    """Records batch calls; fails the receipts named in `fail` (each time) or raises."""

    def __init__(self) -> None:
        self.deletes: list[list[SettleEntry]] = []
        self.visibility: list[list[SettleEntry]] = []
        self.fail: set[str] = set()
        self.raise_once: Exception | None = None

    def _result(self, entries: Sequence[SettleEntry]) -> BatchResult:
        if self.raise_once is not None:
            error, self.raise_once = self.raise_once, None
            raise error
        ok = {e.id: "" for e in entries if e.receipt_handle not in self.fail}
        failed = [
            BatchFailure(e.id, "ReceiptHandleIsInvalid", "bad")
            for e in entries
            if e.receipt_handle in self.fail
        ]
        return BatchResult(ok, failed)

    async def delete_message_batch(
        self, url: str, entries: Sequence[SettleEntry]
    ) -> BatchResult:
        self.deletes.append(list(entries))
        return self._result(entries)

    async def change_visibility_batch(
        self, url: str, entries: Sequence[SettleEntry]
    ) -> BatchResult:
        self.visibility.append(list(entries))
        return self._result(entries)


class Logs:
    def __init__(self) -> None:
        self.records: list[tuple[str, int]] = []

    def __call__(self, message: str, level: int) -> None:
        self.records.append((message, level))


def make(
    transport: FakeTransport,
    *,
    cap: int = 100,
    visibility: int = 30,
    logs: Logs | None = None,
    **flow: Any,
) -> Settler:
    flow.setdefault("settle_wait", 0.01)
    return Settler(
        transport,  # type: ignore[arg-type]
        "url",
        flow=FlowControl(**flow),
        visibility=visibility,
        cap=cap,
        log=logs or Logs(),
    )


def message(settler: Settler, receipt: str) -> SqsRawMessage:
    received = ReceivedMessage(receipt, receipt, "b", {}, 1, None, 0)
    settler.hold(receipt, time.monotonic())
    return SqsRawMessage(received, "q", "url", settler)


async def settle_all(settler: Settler) -> None:
    await asyncio.sleep(settler.flow.settle_wait * 3)
    while settler._sending:
        await asyncio.gather(*settler._sending)


async def test_acks_are_sent_together() -> None:
    transport = FakeTransport()
    settler = make(transport)
    for r in ("a", "b", "c"):
        await settler.ack(message(settler, r))
    assert transport.deletes == []

    await settle_all(settler)

    (call,) = transport.deletes
    assert [e.receipt_handle for e in call] == ["a", "b", "c"]
    assert settler.held == 0


async def test_ten_entries_go_out_at_once() -> None:
    transport = FakeTransport()
    settler = make(transport, settle_wait=60)
    for i in range(10):
        await settler.reject(message(settler, str(i)))
    await asyncio.sleep(0)
    await asyncio.gather(*settler._sending)

    (call,) = transport.deletes
    assert len(call) == 10


async def test_nack_makes_visible_at_once() -> None:
    transport = FakeTransport()
    settler = make(transport)
    m = message(settler, "a")
    await settler.nack(m)
    await settle_all(settler)

    assert transport.visibility == [[SettleEntry("0", "a", 0)]]
    assert m.outcome == "nack"


async def test_second_settlement_is_ignored() -> None:
    transport = FakeTransport()
    settler = make(transport)
    m = message(settler, "a")
    await settler.ack(m)
    await settler.nack(m)
    await settle_all(settler)

    assert len(transport.deletes) == 1
    assert transport.visibility == []


async def test_failed_entry_is_retried_once_then_logged() -> None:
    transport = FakeTransport()
    transport.fail = {"bad"}
    logs = Logs()
    settler = make(transport, logs=logs)
    await settler.ack(message(settler, "bad"))
    await settler.ack(message(settler, "good"))
    await settle_all(settler)
    await settle_all(settler)

    receipts = [[e.receipt_handle for e in call] for call in transport.deletes]
    assert receipts == [["bad", "good"], ["bad"]]
    assert [level for _, level in logs.records] == [logging.WARNING]
    assert "ReceiptHandleIsInvalid" in logs.records[0][0]


async def test_failed_call_counts_every_entry_failed_once() -> None:
    transport = FakeTransport()
    transport.raise_once = ThrottledError("slow down")
    settler = make(transport)
    await settler.ack(message(settler, "a"))
    await settle_all(settler)
    await settle_all(settler)

    assert [[e.receipt_handle for e in c] for c in transport.deletes] == [["a"], ["a"]]


async def test_extend_only_what_runs_out_before_the_next_wake() -> None:
    transport = FakeTransport()
    settler = make(transport, visibility=30)
    message(settler, "fresh")
    old = message(settler, "old")
    settler._held[old.receipt_handle].deadline = time.monotonic() + 5

    await settler.extend(10)

    (call,) = transport.visibility
    assert call == [SettleEntry("0", "old", 30)]
    assert settler._held["old"].deadline > time.monotonic() + 25


async def test_held_past_max_hold_is_dropped() -> None:
    transport = FakeTransport()
    logs = Logs()
    settler = make(transport, cap=1, logs=logs, max_hold=1)
    n = await settler.slots.take(1)
    assert n == 1
    m = message(settler, "a")
    settler._held["a"].since -= 2

    await settler.extend(10)

    assert settler.held == 0
    assert settler.slots.free == 1
    assert transport.visibility == []
    assert logs.records[0][1] == logging.WARNING
    # settling it later does nothing: SQS redelivers it
    await settler.ack(m)
    await settle_all(settler)
    assert transport.deletes == []


async def test_close_returns_held_messages_and_refuses_later_settlement() -> None:
    transport = FakeTransport()
    settler = make(transport, settle_wait=60)
    settler.start()
    m = message(settler, "held")
    await settler.ack(message(settler, "acked"))

    await settler.close()

    assert [[e.receipt_handle for e in c] for c in transport.deletes] == [["acked"]]
    assert transport.visibility == [[SettleEntry("0", "held", 0)]]
    with pytest.raises(IncorrectState):
        await settler.ack(m)
    await settler.close()


async def test_return_now() -> None:
    transport = FakeTransport()
    settler = make(transport, cap=2)
    await settler.slots.take(2)
    message(settler, "a")
    message(settler, "b")

    settler.return_now(["a", "b", "unknown"])
    await settle_all(settler)

    assert [e.receipt_handle for e in transport.visibility[0]] == ["a", "b"]
    assert settler.slots.free == 2


async def test_slots_wait_for_a_free_one() -> None:
    slots = Slots(3)
    assert await slots.take(10) == 3

    waiter = asyncio.create_task(slots.take(10))
    await asyncio.sleep(0)
    assert not waiter.done()

    slots.give(1)
    assert await waiter == 1
    slots.give(0)
    assert slots.free == 0


@pytest.mark.filterwarnings("ignore::pytest.PytestWarning")
def test_flow_control_validation() -> None:
    for bad in ({"polls": 0}, {"max_in_flight": 0}, {"settle_wait": -1}, {"max_hold": 0}):
        with pytest.raises(SetupError):
            FlowControl(**bad)
    assert FlowControl(max_hold=10**6).max_hold == MAX_HOLD
