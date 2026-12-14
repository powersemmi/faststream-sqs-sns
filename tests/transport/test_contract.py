"""Every ``Transport`` operation on both adapters, against LocalStack."""

import asyncio
import json
import time

import pytest

from faststream_sqs_sns._transport import (
    Attribute,
    OutgoingBatchEntry,
    OutgoingMessage,
    ReceivedMessage,
    SettleEntry,
    Transport,
)
from faststream_sqs_sns.exceptions import (
    QueueNotFoundError,
    ServiceUnavailableError,
    SqsServiceError,
    TopicNotFoundError,
)
from tests.conftest import ACCOUNT_ID, REGION

from .conftest import live_settings, make_transport

pytestmark = [pytest.mark.aws, pytest.mark.asyncio]

ATTRIBUTES: dict[str, Attribute] = {
    "s": ("héllo", "String"),
    "n": ("42", "Number"),
    "b": (b"\x00\x01\xff", "Binary"),
}


async def receive(
    transport: Transport, url: str, want: int, *, wait: int = 2
) -> list[ReceivedMessage]:
    got: list[ReceivedMessage] = []
    for _ in range(6):
        got.extend(await transport.receive_message(url, max_messages=10, wait_time=wait))
        if len(got) >= want:
            break
    return got


async def delete_all(
    transport: Transport, url: str, messages: list[ReceivedMessage]
) -> None:
    for start in range(0, len(messages), 10):
        result = await transport.delete_message_batch(
            url,
            [
                SettleEntry(str(i), m.receipt_handle)
                for i, m in enumerate(messages[start : start + 10])
            ],
        )
        assert not result.failed


async def test_region_and_read_timeout(transport: Transport) -> None:
    assert transport.region == REGION
    assert transport.read_timeout == pytest.approx(30.0)


async def test_close_twice(backend: str) -> None:
    t = make_transport(backend, live_settings())
    await t.open()
    await t.close()
    await t.close()


async def test_queue_url_by_name_and_arn(transport: Transport, name: str) -> None:
    url = await transport.create_queue(name, {})
    assert url.endswith(f"/{name}")
    assert await transport.get_queue_url(name) == url
    assert await transport.get_queue_url(name, ACCOUNT_ID) == url


async def test_queue_attributes(transport: Transport, name: str) -> None:
    url = await transport.create_queue(name, {"VisibilityTimeout": "45"})
    attrs = await transport.get_queue_attributes(url, ["VisibilityTimeout", "QueueArn"])
    assert attrs["VisibilityTimeout"] == "45"
    assert attrs["QueueArn"].endswith(f":{name}")

    await transport.set_queue_attributes(url, {"VisibilityTimeout": "50"})
    attrs = await transport.get_queue_attributes(url, ["VisibilityTimeout"])
    assert attrs["VisibilityTimeout"] == "50"


async def test_missing_queue(transport: Transport, name: str) -> None:
    with pytest.raises(QueueNotFoundError) as e:
        await transport.get_queue_url(name)
    assert e.value.__cause__ is not None


async def test_send_to_missing_queue(transport: Transport, name: str) -> None:
    url = await transport.create_queue(name, {})
    missing = url.rsplit("/", 1)[0] + f"/{name}-missing"
    with pytest.raises(QueueNotFoundError):
        await transport.send_message(missing, OutgoingMessage("x", {}))


async def test_service_error_carries_code(transport: Transport, name: str) -> None:
    with pytest.raises(SqsServiceError) as e:
        # LocalStack accepts out-of-range values; an unknown attribute it refuses like AWS
        await transport.create_queue(name, {"Bogus": "1"})
    assert e.value.code == "InvalidAttributeName"
    assert not e.value.retryable


async def test_send_and_receive_attributes(transport: Transport, name: str) -> None:
    url = await transport.create_queue(name, {})
    before = int(time.time() * 1000) - 5000
    sent = await transport.send_message(url, OutgoingMessage("body-1", ATTRIBUTES))
    assert sent.message_id

    (got,) = await receive(transport, url, 1)
    assert got.message_id == sent.message_id
    assert got.body == "body-1"
    assert dict(got.attributes) == ATTRIBUTES
    assert got.receive_count == 1
    assert got.group_id is None
    assert got.sent_timestamp_ms >= before
    assert got.receipt_handle
    await delete_all(transport, url, [got])


async def test_empty_poll(transport: Transport, name: str) -> None:
    url = await transport.create_queue(name, {})
    assert await transport.receive_message(url, max_messages=10, wait_time=0) == []


async def test_long_poll_waits(transport: Transport, name: str) -> None:
    url = await transport.create_queue(name, {})
    start = time.monotonic()
    assert await transport.receive_message(url, max_messages=1, wait_time=2) == []
    assert time.monotonic() - start >= 1.5


async def test_receive_with_visibility(transport: Transport, name: str) -> None:
    url = await transport.create_queue(name, {})
    await transport.send_message(url, OutgoingMessage("v", {}))
    (got,) = await transport.receive_message(
        url, max_messages=1, wait_time=2, visibility_timeout=0
    )
    # visibility 0: the message is visible again at once
    (again,) = await receive(transport, url, 1)
    assert again.message_id == got.message_id
    assert again.receive_count == 2
    await delete_all(transport, url, [again])


async def test_delay(transport: Transport, name: str) -> None:
    url = await transport.create_queue(name, {})
    await transport.send_message(url, OutgoingMessage("later", {}, delay=2))
    assert await transport.receive_message(url, max_messages=1, wait_time=0) == []
    (got,) = await receive(transport, url, 1, wait=3)
    assert got.body == "later"
    await delete_all(transport, url, [got])


async def test_batch_send_receive_delete(transport: Transport, name: str) -> None:
    url = await transport.create_queue(name, {})
    entries = [
        OutgoingBatchEntry(str(i), OutgoingMessage(f"b{i}", ATTRIBUTES))
        for i in range(10)
    ]
    result = await transport.send_message_batch(url, entries)
    assert sorted(result.ok, key=int) == [str(i) for i in range(10)]
    assert all(result.ok.values())
    assert not result.failed

    got = await receive(transport, url, 10)
    assert sorted(m.body for m in got) == sorted(f"b{i}" for i in range(10))
    await delete_all(transport, url, got)


async def test_batch_failed_entry_is_not_raised(transport: Transport, name: str) -> None:
    url = await transport.create_queue(name, {})
    await transport.send_message(url, OutgoingMessage("x", {}))
    (got,) = await receive(transport, url, 1)
    result = await transport.delete_message_batch(
        url,
        [SettleEntry("good", got.receipt_handle), SettleEntry("bad", "not-a-receipt")],
    )
    assert set(result.ok) == {"good"}
    (failure,) = result.failed
    assert failure.id == "bad"
    assert failure.code


async def test_change_visibility_batch(transport: Transport, name: str) -> None:
    url = await transport.create_queue(name, {"VisibilityTimeout": "60"})
    await transport.send_message(url, OutgoingMessage("vis", {}))
    (first,) = await receive(transport, url, 1)
    result = await transport.change_visibility_batch(
        url, [SettleEntry("0", first.receipt_handle, 0)]
    )
    assert set(result.ok) == {"0"}
    (second,) = await receive(transport, url, 1)
    assert second.receive_count == 2
    await delete_all(transport, url, [second])


async def test_fifo(transport: Transport, name: str) -> None:
    url = await transport.create_queue(f"{name}.fifo", {"FifoQueue": "true"})
    await transport.send_message(
        url, OutgoingMessage("f1", {}, group_id="g", deduplication_id="d1")
    )
    result = await transport.send_message_batch(
        url,
        [
            OutgoingBatchEntry(
                "0", OutgoingMessage("f2", {}, group_id="g", deduplication_id="d2")
            )
        ],
    )
    assert not result.failed
    got = await receive(transport, url, 2)
    assert [m.body for m in got] == ["f1", "f2"]
    assert {m.group_id for m in got} == {"g"}
    await delete_all(transport, url, got)


async def test_topic_fan_out(transport: Transport, name: str) -> None:
    arn = await transport.create_topic(name, {})
    assert arn == f"arn:aws:sns:{REGION}:{ACCOUNT_ID}:{name}"
    assert arn in [a async for a in transport.list_topic_arns()]

    url = await transport.create_queue(name, {})
    queue_arn = (await transport.get_queue_attributes(url, ["QueueArn"]))["QueueArn"]
    subscription = await transport.subscribe_queue(
        arn, queue_arn, {"RawMessageDelivery": "true"}
    )
    assert subscription.startswith(arn)

    sent = await transport.publish(arn, OutgoingMessage("t1", ATTRIBUTES))
    assert sent.message_id
    result = await transport.publish_batch(
        arn,
        [OutgoingBatchEntry(str(i), OutgoingMessage(f"t{i + 2}", {})) for i in range(2)],
    )
    assert set(result.ok) == {"0", "1"}
    assert not result.failed

    got = await receive(transport, url, 3)
    by_body = {m.body: m for m in got}
    assert set(by_body) == {"t1", "t2", "t3"}
    # raw delivery: the body and the attributes arrive as published
    assert dict(by_body["t1"].attributes) == ATTRIBUTES
    await delete_all(transport, url, got)


async def test_subscription_attributes(transport: Transport, name: str) -> None:
    arn = await transport.create_topic(name, {})
    url = await transport.create_queue(name, {})
    queue_arn = (await transport.get_queue_attributes(url, ["QueueArn"]))["QueueArn"]
    policy = json.dumps({"kind": ["a"]})
    wanted = {
        "RawMessageDelivery": "true",
        "FilterPolicy": policy,
        "FilterPolicyScope": "MessageAttributes",
    }
    subscription = await transport.subscribe_queue(arn, queue_arn, wanted)
    # the same attributes again: the same subscription
    assert await transport.subscribe_queue(arn, queue_arn, wanted) == subscription

    attributes = await transport.get_subscription_attributes(subscription)
    assert attributes["RawMessageDelivery"] == "true"
    assert json.loads(attributes["FilterPolicy"]) == {"kind": ["a"]}
    assert attributes["FilterPolicyScope"] == "MessageAttributes"

    # other attributes for the same endpoint: the service refuses
    with pytest.raises(SqsServiceError) as e:
        await transport.subscribe_queue(
            arn, queue_arn, wanted | {"FilterPolicy": json.dumps({"kind": ["b"]})}
        )
    # aiobotocore reports the wire code, capo the name of the modeled error
    assert e.value.code in {"InvalidParameter", "InvalidParameterException"}
    assert "already exists" in str(e.value)
    # no attributes at all: the existing subscription
    assert await transport.subscribe_queue(arn, queue_arn, {}) == subscription

    await transport.set_subscription_attribute(
        subscription, "FilterPolicy", json.dumps({"kind": ["b"]})
    )
    attributes = await transport.get_subscription_attributes(subscription)
    assert json.loads(attributes["FilterPolicy"]) == {"kind": ["b"]}


async def test_fifo_topic(transport: Transport, name: str) -> None:
    arn = await transport.create_topic(
        f"{name}.fifo",
        {"FifoTopic": "true", "ContentBasedDeduplication": "true"},
    )
    sent = await transport.publish(arn, OutgoingMessage("ft", {}, group_id="g"))
    assert sent.message_id
    assert sent.sequence_number


async def test_list_topics_pages(transport: Transport, name: str) -> None:
    # ListTopics returns 100 per page; more topics than that need the next token.
    arns = await asyncio.gather(
        *(transport.create_topic(f"{name}-{i}", {}) for i in range(105))
    )
    listed = {a async for a in transport.list_topic_arns()}
    assert set(arns) <= listed


async def test_missing_topic(transport: Transport, name: str) -> None:
    arn = f"arn:aws:sns:{REGION}:{ACCOUNT_ID}:{name}"
    with pytest.raises(TopicNotFoundError):
        await transport.publish(arn, OutgoingMessage("x", {}))


async def test_queue_policy_round_trip(transport: Transport, name: str) -> None:
    url = await transport.create_queue(name, {})
    policy = json.dumps({"Version": "2012-10-17", "Statement": []})
    await transport.set_queue_attributes(url, {"Policy": policy})
    attrs = await transport.get_queue_attributes(url, ["Policy"])
    assert json.loads(attrs["Policy"])["Version"] == "2012-10-17"


async def test_unreachable_endpoint(backend: str) -> None:
    t = make_transport(
        backend, live_settings(endpoint_url="http://127.0.0.1:1", connect_timeout=0.5)
    )
    await t.open()
    try:
        with pytest.raises(ServiceUnavailableError) as e:
            await t.get_queue_url("anything")
        assert e.value.retryable
    finally:
        await t.close()
