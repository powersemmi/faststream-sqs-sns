"""Holds, extends and settles the received messages of one subscriber.

Deletes and visibility changes are batched: a list goes out when it reaches 10 entries or
``settle_wait`` after its first entry. Settling returns once the entry is queued; SQS has no
exactly-once settlement, so no caller waits on the service.
"""

import asyncio
import logging
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from faststream.exceptions import IncorrectState, SetupError

from faststream_sqs_sns._transport import BatchResult, SettleEntry
from faststream_sqs_sns.exceptions import BatchFailure, SqsError

if TYPE_CHECKING:
    from faststream_sqs_sns._transport import Transport
    from faststream_sqs_sns.message import Outcome, SqsRawMessage

__all__ = ("FlowControl", "Settler")

# Entries per DeleteMessageBatch and ChangeMessageVisibilityBatch call.
MAX_ENTRIES = 10
# SQS refuses to extend a receive past 12 hours.
MAX_HOLD = 43200 - 60
# Extend a message this long before its visibility runs out, on top of the wake interval.
EXTEND_MARGIN = 2.0

# (message, level): the broker's logger with the subscriber's log context bound
Log = Callable[[str, int], None]


@dataclass(frozen=True, slots=True, kw_only=True)
class FlowControl:
    """How a subscriber polls, holds and settles messages.

    Attributes:
        polls: concurrent ReceiveMessage loops.
        max_in_flight: messages received and not settled, at most; ``None`` means
            ``max_workers + polls * max_messages``. A poll asks only for free slots, so a slow
            handler stops polling instead of letting messages age invisibly.
        settle_wait: seconds deletes and visibility changes wait to be sent together.
        max_hold: seconds a message is held at most; past it its visibility is no longer
            extended and SQS redelivers it. Capped at 43140 seconds, the 12 hours SQS allows
            a receive, less a minute.
    """

    polls: int = 1
    max_in_flight: int | None = None
    settle_wait: float = 0.05
    max_hold: float = 3600.0

    def __post_init__(self) -> None:
        if self.polls < 1:
            msg = "polls must be at least 1"
            raise SetupError(msg)
        if self.max_in_flight is not None and self.max_in_flight < 1:
            msg = "max_in_flight must be at least 1"
            raise SetupError(msg)
        if self.settle_wait < 0:
            msg = "settle_wait must not be negative"
            raise SetupError(msg)
        if self.max_hold <= 0:
            msg = "max_hold must be positive"
            raise SetupError(msg)
        if self.max_hold > MAX_HOLD:
            object.__setattr__(self, "max_hold", float(MAX_HOLD))


class Slots:
    """The in-flight cap: a poll takes up to ``want`` free slots before it receives."""

    __slots__ = ("_available", "free")

    def __init__(self, cap: int) -> None:
        self.free = cap
        self._available = asyncio.Event()
        self._available.set()

    async def take(self, want: int) -> int:
        """Wait for a free slot, then take up to ``want``."""
        while self.free == 0:
            self._available.clear()
            await self._available.wait()
        n = min(want, self.free)
        self.free -= n
        return n

    def give(self, n: int) -> None:
        if n:
            self.free += n
            self._available.set()


@dataclass(slots=True)
class _Held:
    deadline: float
    since: float


@dataclass(slots=True)
class _Pending:
    receipt: str
    retried: bool = False


class _Lane:
    """One list of entries waiting to go out: deletes, or visibility 0."""

    __slots__ = ("entries", "name", "timer", "visibility")

    def __init__(self, name: str, visibility: int | None) -> None:
        self.name = name
        self.visibility = visibility
        self.entries: list[_Pending] = []
        self.timer: asyncio.TimerHandle | None = None


class Settler:
    """Holds, extends and settles the messages of one queue for one subscriber."""

    __slots__ = (
        "_closed",
        "_deletes",
        "_extender",
        "_held",
        "_log",
        "_returns",
        "_sending",
        "_transport",
        "flow",
        "slots",
        "url",
        "visibility",
    )

    def __init__(
        self,
        transport: "Transport",
        url: str,
        *,
        flow: FlowControl,
        visibility: int,
        cap: int,
        log: Log,
    ) -> None:
        self._transport = transport
        self.url = url
        self.flow = flow
        self.visibility = visibility
        self._log = log
        self.slots = Slots(cap)

        # receipt handle -> deadline of its visibility and when it was received
        self._held: dict[str, _Held] = {}
        self._deletes = _Lane("Deleting", None)
        self._returns = _Lane("Returning", 0)
        self._sending: set[asyncio.Task[None]] = set()
        self._extender: asyncio.Task[None] | None = None
        self._closed = False

    @property
    def held(self) -> int:
        """Messages held and not settled."""
        return len(self._held)

    @property
    def closed(self) -> bool:
        return self._closed

    def start(self) -> None:
        if self._extender is None:
            self._extender = asyncio.create_task(self._extend_loop())

    def hold(self, receipt: str, received_at: float) -> None:
        """Hold a message received by a call that started at ``received_at`` (monotonic).

        The slot was taken before the receive.
        """
        self._held[receipt] = _Held(received_at + self.visibility, received_at)

    async def ack(self, message: "SqsRawMessage") -> None:
        self._settle(message, "ack", self._deletes)

    async def reject(self, message: "SqsRawMessage") -> None:
        self._settle(message, "reject", self._deletes)

    async def nack(self, message: "SqsRawMessage") -> None:
        self._settle(message, "nack", self._returns)

    def _settle(self, message: "SqsRawMessage", outcome: "Outcome", lane: _Lane) -> None:
        if self._closed:
            msg = "The subscriber is stopped: the message can no longer be settled."
            raise IncorrectState(msg)
        message.outcome = outcome
        receipt = message.receipt_handle
        # removed before the call goes out, so the extender never extends a settled message
        if self._held.pop(receipt, None) is None:
            # settled twice, or dropped after max_hold: the slot is already free
            return
        self.slots.give(1)
        self._queue(lane, (_Pending(receipt),))

    def return_now(self, receipts: Iterable[str]) -> None:
        """Make held messages visible again at once, without handling them."""
        pending = []
        for receipt in receipts:
            if self._held.pop(receipt, None) is not None:
                self.slots.give(1)
                pending.append(_Pending(receipt))
        if pending:
            self._queue(self._returns, pending)

    def _queue(self, lane: _Lane, pending: Iterable[_Pending]) -> None:
        lane.entries.extend(pending)
        while len(lane.entries) >= MAX_ENTRIES:
            chunk, lane.entries = lane.entries[:MAX_ENTRIES], lane.entries[MAX_ENTRIES:]
            self._spawn(lane, chunk)
        if lane.entries and lane.timer is None:
            loop = asyncio.get_running_loop()
            lane.timer = loop.call_later(self.flow.settle_wait, self._flush_lane, lane)
        elif not lane.entries and lane.timer is not None:
            lane.timer.cancel()
            lane.timer = None

    def _flush_lane(self, lane: _Lane) -> None:
        lane.timer = None
        entries, lane.entries = lane.entries, []
        for start in range(0, len(entries), MAX_ENTRIES):
            self._spawn(lane, entries[start : start + MAX_ENTRIES])

    def _spawn(self, lane: _Lane, chunk: list[_Pending]) -> None:
        task = asyncio.create_task(self._send(lane, chunk))
        self._sending.add(task)
        task.add_done_callback(self._sending.discard)

    async def _send(self, lane: _Lane, chunk: Sequence[_Pending]) -> None:
        entries = [
            SettleEntry(str(i), p.receipt, lane.visibility) for i, p in enumerate(chunk)
        ]
        try:
            if lane.visibility is None:
                result = await self._transport.delete_message_batch(self.url, entries)
            else:
                result = await self._transport.change_visibility_batch(self.url, entries)
        except SqsError as e:
            # The whole call failed: every entry counts as failed once.
            result = BatchResult(
                {},
                [BatchFailure(entry.id, type(e).__name__, str(e)) for entry in entries],
            )
        if not result.failed:
            return

        retry: list[_Pending] = []
        for failure in result.failed:
            pending = chunk[int(failure.id)]
            if pending.retried or self._closed:
                # SQS's own rule takes over: a missed delete is redelivered after the
                # visibility timeout.
                self._log(
                    f"{lane.name} a message failed: {failure.code} {failure.message}",
                    logging.WARNING,
                )
            else:
                retry.append(_Pending(pending.receipt, retried=True))
        if retry:
            self._queue(lane, retry)

    async def _extend_loop(self) -> None:
        interval = self.visibility / 3
        while True:
            await asyncio.sleep(interval)
            await self.extend(interval)

    async def extend(self, interval: float) -> None:
        """Extend every held message whose visibility runs out before the next wake."""
        now = time.monotonic()
        horizon = now + interval + EXTEND_MARGIN
        due: list[str] = []
        for receipt, held in list(self._held.items()):
            if now - held.since >= self.flow.max_hold:
                # SQS makes it visible again when its visibility runs out; the handler still
                # running on it is not cancelled.
                del self._held[receipt]
                self.slots.give(1)
                self._log(
                    f"A message was held over max_hold={self.flow.max_hold}s: SQS will "
                    "redeliver it",
                    logging.WARNING,
                )
            elif held.deadline < horizon:
                due.append(receipt)

        for start in range(0, len(due), MAX_ENTRIES):
            chunk = due[start : start + MAX_ENTRIES]
            entries = [
                SettleEntry(str(i), r, self.visibility) for i, r in enumerate(chunk)
            ]
            try:
                result = await self._transport.change_visibility_batch(self.url, entries)
            except SqsError as e:
                self._log(f"Extending visibility failed: {e!r}", logging.WARNING)
                continue
            deadline = time.monotonic() + self.visibility
            for entry_id in result.ok:
                if (kept := self._held.get(chunk[int(entry_id)])) is not None:
                    kept.deadline = deadline
            for failure in result.failed:
                self._log(
                    f"Extending visibility of a message failed: {failure.code} "
                    f"{failure.message}; it may be redelivered while its handler runs",
                    logging.WARNING,
                )

    async def close(self) -> None:
        """Send what is queued, return every held message, stop extending."""
        if self._closed:
            return
        self._closed = True
        if self._extender is not None:
            self._extender.cancel()
            self._extender = None
        # A message still held goes back at once instead of after its visibility timeout.
        receipts = list(self._held)
        self._held.clear()
        self.slots.give(len(receipts))
        self._returns.entries.extend(_Pending(r, retried=True) for r in receipts)
        for lane in (self._deletes, self._returns):
            if lane.timer is not None:
                lane.timer.cancel()
            self._flush_lane(lane)
        while self._sending:
            await asyncio.gather(*self._sending, return_exceptions=True)
