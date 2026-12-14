"""The filter policy cases of the in-process matcher, answered by SNS on LocalStack.

Every case gets a topic and a queue of its own, subscribed with the case's policy; all cases
are published at once and each queue is read once. The in-process matcher is held to the
same table in ``tests/unit/test_filter_matching.py``.
"""

import asyncio
import json
from itertools import starmap
from typing import cast
from uuid import uuid4

import pytest

from faststream_sqs_sns._transport import Attribute, OutgoingMessage, Transport
from tests.filter_cases import CASES, FilterCase

pytestmark = [pytest.mark.aws, pytest.mark.asyncio]

LIVE = [c for c in CASES if c.live]
# What SNS answered, per backend: the whole table is published in one pass.
_ANSWERS: dict[str, dict[str, bool]] = {}


def _attributes(case: FilterCase) -> dict[str, Attribute]:
    out: dict[str, Attribute] = {}
    for name, (value, data_type) in case.attributes.items():
        if data_type.startswith("Binary"):
            out[name] = (value.encode(), "Binary")
        else:
            # custom types such as String.Array travel as the caller spells them
            out[name] = cast("Attribute", (value, data_type))
    return out


async def _answer_all(transport: Transport) -> dict[str, bool]:
    tag = uuid4().hex[:12]

    async def publish(index: int, case: FilterCase) -> tuple[str, str]:
        name = f"fp-{tag}-{index}"
        topic = await transport.create_topic(name, {})
        url = await transport.create_queue(name, {})
        queue_arn = (await transport.get_queue_attributes(url, ["QueueArn"]))["QueueArn"]
        await transport.subscribe_queue(
            topic,
            queue_arn,
            {
                "RawMessageDelivery": "true",
                "FilterPolicyScope": case.scope,
                "FilterPolicy": json.dumps(case.policy),
            },
        )
        await transport.publish(topic, OutgoingMessage(case.body, _attributes(case)))
        return case.id, url

    published = await asyncio.gather(*starmap(publish, enumerate(LIVE)))

    async def delivered(url: str) -> bool:
        return bool(await transport.receive_message(url, max_messages=1, wait_time=2))

    answers = await asyncio.gather(*(delivered(url) for _, url in published))
    return {
        case_id: answer for (case_id, _), answer in zip(published, answers, strict=True)
    }


@pytest.mark.parametrize("case", LIVE, ids=[c.id for c in LIVE])
async def test_sns_agrees_with_the_case(
    transport: Transport, backend: str, case: FilterCase
) -> None:
    if backend not in _ANSWERS:
        _ANSWERS[backend] = await _answer_all(transport)
    assert _ANSWERS[backend][case.id] is case.delivered
