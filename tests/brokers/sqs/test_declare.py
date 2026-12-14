"""Declaration and resolution of queues and topics against LocalStack."""

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio
from faststream.exceptions import SetupError

from faststream_sqs_sns import (
    FilterPolicy,
    RedrivePolicy,
    SnsTopic,
    SqsMessage,
    SqsQueue,
)
from faststream_sqs_sns._transport import Transport
from faststream_sqs_sns.exceptions import (
    QueueNotFoundError,
    SqsServiceError,
    TopicNotFoundError,
)
from tests.conftest import ACCOUNT_ID, REGION

from .basic import make_broker
from .test_live import connected, open_raw, pull, running, until

pytestmark = [pytest.mark.aws, pytest.mark.asyncio]


@pytest_asyncio.fixture()
async def raw(backend: str) -> AsyncIterator[Transport]:
    async with open_raw(backend) as transport:
        yield transport


def topic_arn_of(name: str) -> str:
    return f"arn:aws:sns:{REGION}:{ACCOUNT_ID}:{name}"


async def policy_of(raw: Transport, url: str) -> dict[str, Any]:
    attributes = await raw.get_queue_attributes(url, ["Policy"])
    policy: dict[str, Any] = json.loads(attributes["Policy"])
    return policy


async def test_declare_with_redrive_creates_both_queues(
    queue: str, raw: Transport
) -> None:
    dlq = f"{queue}-dlq"
    schema = SqsQueue(queue, redrive=RedrivePolicy(dlq, max_receive_count=2))
    async with connected(make_broker()) as broker:
        url = await broker.declare_queue(schema)
        # declaring the same queue again changes nothing
        assert await broker.declare_queue(schema) == url

    dlq_url = await raw.get_queue_url(dlq)
    dlq_arn = (await raw.get_queue_attributes(dlq_url, ["QueueArn"]))["QueueArn"]
    attributes = await raw.get_queue_attributes(url, ["RedrivePolicy"])
    redrive = json.loads(attributes["RedrivePolicy"])
    assert redrive["deadLetterTargetArn"] == dlq_arn
    assert int(redrive["maxReceiveCount"]) == 2


async def test_declare_with_other_attributes_is_refused(queue: str) -> None:
    async with connected(make_broker()) as broker:
        await broker.declare_queue(SqsQueue(queue, visibility_timeout=40))
        with pytest.raises(SqsServiceError) as info:
            await broker.declare_queue(SqsQueue(queue, visibility_timeout=50))
    assert info.value.code == "QueueNameExists"


async def test_declare_queue_and_topic_return_url_and_arn(queue: str) -> None:
    topic = f"t-{queue}"
    async with connected(make_broker()) as broker:
        url = await broker.declare_queue(queue)
        arn = await broker.declare_topic(topic)

    assert url.startswith("http")
    assert url.endswith(f"/{queue}")
    assert arn == topic_arn_of(topic)


async def test_topic_publish_arrives_unchanged_through_a_declared_subscription(
    queue: str, raw: Transport
) -> None:
    topic = f"t-{queue}"
    broker = make_broker()
    seen: list[dict[str, Any]] = []

    @broker.subscriber(
        SqsQueue(queue, declare=True, wait_time=1), topic=SnsTopic(topic, declare=True)
    )
    async def h(msg: SqsMessage) -> None:
        seen.append({
            "body": msg.body,
            "headers": dict(msg.headers),
            "cid": msg.correlation_id,
        })

    async with running(broker):
        url = broker.subscribers[0].url  # type: ignore[attr-defined]
        policy = await policy_of(raw, url)
        (statement,) = policy["Statement"]
        assert statement["Sid"] == f"faststream-sns-{topic}"
        assert statement["Condition"]["ArnEquals"]["aws:SourceArn"] == topic_arn_of(topic)

        await broker.publish(
            "payload",
            SnsTopic(topic),
            headers={"s": "t", "n": 3, "b": b"\x00\x01"},
            correlation_id="cid-7",
        )
        await until(lambda: bool(seen))

    # raw delivery: no SNS envelope around the body, attributes keep their types
    assert seen[0]["body"] == b"payload"
    assert seen[0]["headers"]["s"] == "t"
    assert seen[0]["headers"]["n"] == "3"
    assert seen[0]["headers"]["b"] == b"\x00\x01"
    assert seen[0]["cid"] == "cid-7"


async def test_second_topic_keeps_the_first_statement(queue: str, raw: Transport) -> None:
    first, second = f"t1-{queue}", f"t2-{queue}"
    broker = make_broker()
    bodies: list[bytes] = []

    @broker.subscriber(
        SqsQueue(queue, declare=True, wait_time=1), topic=SnsTopic(first, declare=True)
    )
    async def a(msg: SqsMessage) -> None:
        bodies.append(msg.body)

    @broker.subscriber(
        SqsQueue(queue, declare=True, wait_time=1), topic=SnsTopic(second, declare=True)
    )
    async def b(msg: SqsMessage) -> None:
        bodies.append(msg.body)

    async with running(broker):
        url = broker.subscribers[0].url  # type: ignore[attr-defined]
        policy = await policy_of(raw, url)
        sids = sorted(s["Sid"] for s in policy["Statement"])
        assert sids == sorted([f"faststream-sns-{first}", f"faststream-sns-{second}"])

        # both subscriptions are live
        await broker.publish("from-first", SnsTopic(first))
        await broker.publish("from-second", SnsTopic(second))
        await until(lambda: len(bodies) == 2)

    assert sorted(bodies) == [b"from-first", b"from-second"]


async def test_fifo_topic_with_standard_queue_is_a_setup_error(queue: str) -> None:
    broker = make_broker()
    broker.subscriber(
        SqsQueue(queue, declare=True, wait_time=1),
        topic=SnsTopic(f"t-{queue}.fifo", declare=True),
    )
    try:
        with pytest.raises(SetupError):
            await broker.start()
    finally:
        await broker.stop()


async def test_fifo_mismatch_makes_no_service_call(queue: str, raw: Transport) -> None:
    topic = f"t-{queue}.fifo"
    broker = make_broker()
    broker.subscriber(
        SqsQueue(queue, declare=True, wait_time=1), topic=SnsTopic(topic, declare=True)
    )
    try:
        with pytest.raises(SetupError):
            await broker.start()
    finally:
        await broker.stop()

    with pytest.raises(QueueNotFoundError):
        await raw.get_queue_url(queue)


async def _topic_with_queue(raw: Transport, queue: str, topic: str) -> str:
    """A topic that delivers raw to a queue, built with the raw transport only."""
    url = await raw.create_queue(queue, {})
    queue_arn = (await raw.get_queue_attributes(url, ["QueueArn"]))["QueueArn"]
    arn = await raw.create_topic(topic, {})
    await raw.subscribe_queue(arn, queue_arn, {"RawMessageDelivery": "true"})
    return url


async def test_bare_topic_name_with_account_id_skips_list_topics(
    queue: str, raw: Transport, monkeypatch: pytest.MonkeyPatch
) -> None:
    topic = f"t-{queue}"
    url = await _topic_with_queue(raw, queue, topic)
    async with connected(make_broker(account_id=ACCOUNT_ID)) as broker:
        transport = broker.config.transport

        def forbidden() -> Any:
            msg = "ListTopics was called"
            raise AssertionError(msg)

        monkeypatch.setattr(transport, "list_topic_arns", forbidden)
        await broker.publish("by-account", SnsTopic(topic))

    assert [m.body for m in await pull(raw, url, 1)] == ["by-account"]


async def test_bare_topic_name_without_account_id_lists_topics_once(
    queue: str, raw: Transport, monkeypatch: pytest.MonkeyPatch
) -> None:
    topic = f"t-{queue}"
    url = await _topic_with_queue(raw, queue, topic)
    async with connected(make_broker()) as broker:
        transport = broker.config.transport
        original = transport.list_topic_arns
        calls: list[int] = []

        def counting() -> Any:
            calls.append(1)
            return original()

        monkeypatch.setattr(transport, "list_topic_arns", counting)
        await broker.publish("one", SnsTopic(topic))
        await broker.publish("two", SnsTopic(topic))

    assert len(calls) == 1
    assert sorted(m.body for m in await pull(raw, url, 2)) == ["one", "two"]


async def test_missing_topic_raises_topic_not_found(queue: str) -> None:
    async with connected(make_broker()) as broker:
        with pytest.raises(TopicNotFoundError):
            await broker.publish("x", SnsTopic(f"t-{queue}"))


async def test_missing_topic_with_account_id_raises_topic_not_found(queue: str) -> None:
    # the ARN is built, not looked up: the service's refusal is what reports it
    async with connected(make_broker(account_id=ACCOUNT_ID)) as broker:
        with pytest.raises(TopicNotFoundError):
            await broker.publish("x", SnsTopic(f"t-{queue}"))


async def test_declared_queue_without_subscribers_still_serves_a_publisher(
    queue: str, raw: Transport
) -> None:
    async with connected(make_broker()) as broker:
        await broker.publish("p", SqsQueue(queue, declare=True, wait_time=1))
        await asyncio.sleep(0)
    url = await raw.get_queue_url(queue)
    assert [m.body for m in await pull(raw, url, 1)] == ["p"]


async def subscription_of(raw: Transport, queue: str, topic: str) -> dict[str, str]:
    url = await raw.get_queue_url(queue)
    queue_arn = (await raw.get_queue_attributes(url, ["QueueArn"]))["QueueArn"]
    # no attributes: SNS returns the existing subscription as it is
    arn = await raw.subscribe_queue(topic_arn_of(topic), queue_arn, {})
    return await raw.get_subscription_attributes(arn)


def filtered_broker(
    queue: str, topic: str, policy: FilterPolicy | None, seen: list[bytes]
) -> Any:
    broker = make_broker()

    @broker.subscriber(
        SqsQueue(queue, declare=True, wait_time=1),
        topic=SnsTopic(topic, declare=True),
        filter_policy=policy,
    )
    async def h(msg: SqsMessage) -> None:
        seen.append(msg.body)

    return broker


async def test_filter_policy_lets_only_matching_messages_through(queue: str) -> None:
    topic = f"t-{queue}"
    seen: list[bytes] = []
    broker = filtered_broker(queue, topic, FilterPolicy({"kind": ["order"]}), seen)

    async with running(broker):
        await broker.publish("skipped", SnsTopic(topic), headers={"kind": "refund"})
        await broker.publish("no-attribute", SnsTopic(topic))
        await broker.publish("taken", SnsTopic(topic), headers={"kind": "order"})
        await until(lambda: bool(seen))
        # what SNS dropped never arrives after the match
        await asyncio.sleep(1)

    assert seen == [b"taken"]


async def test_body_scope_filter(queue: str) -> None:
    topic = f"t-{queue}"
    seen: list[bytes] = []
    policy = FilterPolicy(
        {"order": {"total": [{"numeric": [">", 100]}]}}, scope="MessageBody"
    )
    broker = filtered_broker(queue, topic, policy, seen)

    async with running(broker):
        await broker.publish({"order": {"total": 50}}, SnsTopic(topic))
        await broker.publish({"order": {"total": 150}}, SnsTopic(topic))
        await until(lambda: bool(seen))
        await asyncio.sleep(1)

    assert seen == [b'{"order":{"total":150}}']


async def test_a_restart_applies_a_changed_or_removed_policy(
    queue: str, raw: Transport
) -> None:
    topic = f"t-{queue}"
    seen: list[bytes] = []
    first = FilterPolicy({"kind": ["order"]})
    async with running(filtered_broker(queue, topic, first, seen)):
        pass
    attributes = await subscription_of(raw, queue, topic)
    assert json.loads(attributes["FilterPolicy"]) == {"kind": ["order"]}
    assert attributes["RawMessageDelivery"] == "true"

    nested = FilterPolicy({"order": {"kind": ["refund"]}}, scope="MessageBody")
    async with running(filtered_broker(queue, topic, nested, seen)):
        pass
    attributes = await subscription_of(raw, queue, topic)
    assert json.loads(attributes["FilterPolicy"]) == {"order": {"kind": ["refund"]}}
    assert attributes["FilterPolicyScope"] == "MessageBody"

    broker = filtered_broker(queue, topic, None, seen)
    async with running(broker):
        attributes = await subscription_of(raw, queue, topic)
        assert json.loads(attributes.get("FilterPolicy") or "{}") == {}
        # no policy: every message arrives
        await broker.publish("any", SnsTopic(topic))
        await until(lambda: bool(seen))

    assert seen == [b"any"]


async def test_a_policy_sns_refuses_is_a_setup_error_before_any_call() -> None:
    with pytest.raises(SetupError):
        FilterPolicy({"a": {"b": ["c"]}})
