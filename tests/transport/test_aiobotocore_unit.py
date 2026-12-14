"""The aiobotocore adapter without a network: error mapping, config and request shapes."""

import importlib.util
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from botocore.config import Config
from botocore.exceptions import (
    ClientError,
    ConnectTimeoutError,
    ConnectionClosedError,
    EndpointConnectionError,
    ReadTimeoutError,
)

from faststream_sqs_sns._transport import (
    Attribute,
    AwsCredentials,
    ConnectionSettings,
    OutgoingBatchEntry,
    OutgoingMessage,
    SettleEntry,
)
from faststream_sqs_sns._transport.aiobotocore import AiobotocoreTransport
from faststream_sqs_sns.exceptions import (
    InvalidReceiptError,
    QueueNotFoundError,
    ServiceUnavailableError,
    SqsServiceError,
    ThrottledError,
    TopicNotFoundError,
)

pytestmark = pytest.mark.asyncio

URL = "http://localhost:1/000000000000/q"
ARN = "arn:aws:sns:us-east-1:000000000000:t"


def settings(**overrides: Any) -> ConnectionSettings:
    values: dict[str, Any] = {
        "region": "eu-west-1",
        "endpoint_url": "http://localhost:1",
        "credentials": AwsCredentials("k", "s", "tok"),
    }
    values.update(overrides)
    return ConnectionSettings(**values)


@pytest_asyncio.fixture()
async def transport() -> AsyncIterator[AiobotocoreTransport]:
    t = AiobotocoreTransport(settings())
    await t.open()
    try:
        yield t
    finally:
        await t.close()


def modeled(client: Any, name: str) -> ClientError:
    cls = getattr(client.exceptions, name)
    return cls({"Error": {"Code": name, "Message": "boom"}}, "Op")


def client_error(code: str, status: int) -> ClientError:
    return ClientError(
        {
            "Error": {"Code": code, "Message": "boom"},
            "ResponseMetadata": {"HTTPStatusCode": status},
        },
        "Op",
    )


# one call per client that reaches the service
SQS_CALL = ("get_queue_url", "get_queue_url", ("q",))
SNS_CALL = ("publish", "publish", (ARN, OutgoingMessage("x", {})))


async def call(t: AiobotocoreTransport, method: str, args: tuple[Any, ...]) -> Any:
    return await getattr(t, method)(*args)


@pytest.mark.parametrize(
    ("exc_name", "expected"),
    (
        ("QueueDoesNotExist", QueueNotFoundError),
        ("RequestThrottled", ThrottledError),
        ("KmsThrottled", ThrottledError),
        ("ReceiptHandleIsInvalid", InvalidReceiptError),
        ("MessageNotInflight", InvalidReceiptError),
    ),
)
async def test_sqs_modeled_errors(
    transport: AiobotocoreTransport, exc_name: str, expected: type[Exception]
) -> None:
    sqs: Any = transport._sqs
    original = modeled(transport._sqs, exc_name)
    sqs.get_queue_url = AsyncMock(side_effect=original)
    with pytest.raises(expected) as e:
        await transport.get_queue_url("q")
    assert e.value.__cause__ is original


@pytest.mark.parametrize(
    ("exc_name", "expected"),
    (
        ("NotFoundException", TopicNotFoundError),
        ("ThrottledException", ThrottledError),
        ("KMSThrottlingException", ThrottledError),
    ),
)
async def test_sns_modeled_errors(
    transport: AiobotocoreTransport, exc_name: str, expected: type[Exception]
) -> None:
    sns: Any = transport._sns
    original = modeled(transport._sns, exc_name)
    sns.publish = AsyncMock(side_effect=original)
    with pytest.raises(expected) as e:
        await transport.publish(ARN, OutgoingMessage("x", {}))
    assert e.value.__cause__ is original


async def test_throttled_is_retryable(transport: AiobotocoreTransport) -> None:
    sqs: Any = transport._sqs
    sqs.get_queue_url = AsyncMock(side_effect=modeled(transport._sqs, "RequestThrottled"))
    with pytest.raises(ThrottledError) as e:
        await transport.get_queue_url("q")
    assert e.value.retryable


@pytest.mark.parametrize(
    "exc",
    (
        EndpointConnectionError(endpoint_url="http://x"),
        ConnectTimeoutError(endpoint_url="http://x"),
        ReadTimeoutError(endpoint_url="http://x"),
        ConnectionClosedError(endpoint_url="http://x"),
    ),
)
async def test_network_errors(transport: AiobotocoreTransport, exc: Exception) -> None:
    sqs: Any = transport._sqs
    sns: Any = transport._sns
    sqs.get_queue_url = AsyncMock(side_effect=exc)
    sns.publish = AsyncMock(side_effect=exc)
    with pytest.raises(ServiceUnavailableError) as e:
        await transport.get_queue_url("q")
    assert e.value.retryable
    assert e.value.__cause__ is exc
    with pytest.raises(ServiceUnavailableError):
        await transport.publish(ARN, OutgoingMessage("x", {}))


@pytest.mark.parametrize(
    ("status", "retryable"),
    ((429, True), (500, True), (503, True), (599, True), (400, False), (403, False)),
)
async def test_other_client_error(
    transport: AiobotocoreTransport, status: int, retryable: bool
) -> None:
    sqs: Any = transport._sqs
    sns: Any = transport._sns
    original = client_error("AccessDenied", status)
    sqs.get_queue_url = AsyncMock(side_effect=original)
    sns.publish = AsyncMock(side_effect=original)
    for coro in (
        transport.get_queue_url("q"),
        transport.publish(ARN, OutgoingMessage("x", {})),
    ):
        with pytest.raises(SqsServiceError) as e:
            await coro
        assert e.value.code == "AccessDenied"
        assert e.value.retryable is retryable
        assert e.value.__cause__ is original


async def test_error_without_status_is_not_retryable(
    transport: AiobotocoreTransport,
) -> None:
    sqs: Any = transport._sqs
    sqs.get_queue_url = AsyncMock(
        side_effect=ClientError({"Error": {"Code": "Weird"}}, "Op")
    )
    with pytest.raises(SqsServiceError) as e:
        await transport.get_queue_url("q")
    assert e.value.code == "Weird"
    assert not e.value.retryable


async def test_unrelated_errors_pass_through(transport: AiobotocoreTransport) -> None:
    sqs: Any = transport._sqs
    sqs.get_queue_url = AsyncMock(side_effect=KeyError("x"))
    with pytest.raises(KeyError):
        await transport.get_queue_url("q")


async def test_every_operation_maps_errors(transport: AiobotocoreTransport) -> None:
    boom = modeled(transport._sqs, "QueueDoesNotExist")
    for name in (
        "get_queue_url",
        "get_queue_attributes",
        "create_queue",
        "set_queue_attributes",
        "send_message",
        "send_message_batch",
        "receive_message",
        "delete_message_batch",
        "change_message_visibility_batch",
    ):
        setattr(transport._sqs, name, AsyncMock(side_effect=boom))
    msg = OutgoingMessage("x", {})
    entry = OutgoingBatchEntry("0", msg)
    settle = SettleEntry("0", "rh", 1)
    calls = (
        transport.get_queue_url("q"),
        transport.get_queue_attributes(URL, ["All"]),
        transport.create_queue("q", {}),
        transport.set_queue_attributes(URL, {"a": "b"}),
        transport.send_message(URL, msg),
        transport.send_message_batch(URL, [entry]),
        transport.receive_message(URL, max_messages=1, wait_time=0),
        transport.delete_message_batch(URL, [settle]),
        transport.change_visibility_batch(URL, [settle]),
    )
    for coro in calls:
        with pytest.raises(QueueNotFoundError):
            await coro

    boom_sns = modeled(transport._sns, "NotFoundException")
    for name in (
        "create_topic",
        "list_topics",
        "subscribe",
        "get_subscription_attributes",
        "set_subscription_attributes",
        "publish",
        "publish_batch",
    ):
        setattr(transport._sns, name, AsyncMock(side_effect=boom_sns))
    sns_calls = (
        transport.create_topic("t", {}),
        transport.subscribe_queue(ARN, "arn:q", {}),
        transport.get_subscription_attributes("s"),
        transport.set_subscription_attribute("s", "FilterPolicy", "{}"),
        transport.publish(ARN, msg),
        transport.publish_batch(ARN, [entry]),
    )
    for coro in sns_calls:
        with pytest.raises(TopicNotFoundError):
            await coro
    with pytest.raises(TopicNotFoundError):
        _ = [a async for a in transport.list_topic_arns()]


# config -------------------------------------------------------------------------------------


async def test_default_config_values() -> None:
    t = AiobotocoreTransport(settings(read_timeout=12.0, max_connections=7))
    assert t.read_timeout == pytest.approx(12.0)
    await t.open()
    try:
        sqs_config = t._sqs.meta.config
        sns_config = t._sns.meta.config
        assert sqs_config.max_pool_connections == 7
        assert sqs_config.connect_timeout == pytest.approx(5.0)
        assert sqs_config.read_timeout == pytest.approx(12.0)
        assert sns_config.max_pool_connections == 10
        assert t.region == "eu-west-1"
    finally:
        await t.close()


async def test_user_config_wins() -> None:
    t = AiobotocoreTransport(
        settings(read_timeout=12.0),
        config=Config(read_timeout=99, retries={"max_attempts": 1}),
    )
    assert t.read_timeout == pytest.approx(99)
    await t.open()
    try:
        assert t._sqs.meta.config.read_timeout == pytest.approx(99)
        assert t._sqs.meta.config.connect_timeout == pytest.approx(5.0)
        assert t._sqs.meta.config.retries["total_max_attempts"] == 2
        assert t._sns.meta.config.read_timeout == pytest.approx(99)
    finally:
        await t.close()


async def test_session_credentials_and_endpoint_reach_both_clients() -> None:
    t = AiobotocoreTransport(settings())
    await t.open()
    try:
        for client in (t._sqs, t._sns):
            assert client.meta.endpoint_url == "http://localhost:1"
            assert client.meta.region_name == "eu-west-1"
    finally:
        await t.close()


async def test_absent_settings_are_omitted() -> None:
    created: list[dict[str, Any]] = []

    class Session:
        def create_client(self, service: str, **kwargs: Any) -> Any:
            created.append({"service": service, **kwargs})
            msg = "stop"
            raise RuntimeError(msg)

    t = AiobotocoreTransport(ConnectionSettings(), session=Session())
    with pytest.raises(RuntimeError, match="stop"):
        await t.open()
    (first,) = created
    assert set(first) == {"service", "config"}


async def test_credentials_without_token() -> None:
    created: list[dict[str, Any]] = []

    class Session:
        def create_client(self, service: str, **kwargs: Any) -> Any:
            created.append(kwargs)
            msg = "stop"
            raise RuntimeError(msg)

    t = AiobotocoreTransport(
        ConnectionSettings(credentials=AwsCredentials("k", "s")),
        session=Session(),
    )
    with pytest.raises(RuntimeError, match="stop"):
        await t.open()
    assert created[0]["aws_access_key_id"] == "k"
    assert created[0]["aws_secret_access_key"] == "s"
    assert "aws_session_token" not in created[0]


async def test_close_is_idempotent_and_open_twice_is_harmless() -> None:
    t = AiobotocoreTransport(settings())
    await t.close()
    await t.open()
    sqs = t._sqs
    await t.open()
    assert t._sqs is sqs
    await t.close()
    await t.close()


async def test_region_before_open_is_an_error() -> None:
    t = AiobotocoreTransport(settings())
    with pytest.raises(RuntimeError, match="open"):
        _ = t.region


# request shapes -------------------------------------------------------------------------------

ATTRS: dict[str, Attribute] = {
    "s": ("héllo", "String"),
    "n": ("42", "Number"),
    "b": (b"\x00\x01", "Binary"),
}
WIRE = {
    "s": {"DataType": "String", "StringValue": "héllo"},
    "n": {"DataType": "Number", "StringValue": "42"},
    "b": {"DataType": "Binary", "BinaryValue": b"\x00\x01"},
}


async def test_send_message_shape(transport: AiobotocoreTransport) -> None:
    sqs: Any = transport._sqs
    mock = AsyncMock(return_value={"MessageId": "m1", "SequenceNumber": "7"})
    sqs.send_message = mock
    result = await transport.send_message(
        URL, OutgoingMessage("body", ATTRS, group_id="g", deduplication_id="d", delay=3)
    )
    assert (result.message_id, result.sequence_number) == ("m1", "7")
    mock.assert_awaited_once_with(
        QueueUrl=URL,
        MessageBody="body",
        MessageAttributes=WIRE,
        MessageGroupId="g",
        MessageDeduplicationId="d",
        DelaySeconds=3,
    )


async def test_send_message_minimal_shape(transport: AiobotocoreTransport) -> None:
    sqs: Any = transport._sqs
    mock = AsyncMock(return_value={"MessageId": "m1"})
    sqs.send_message = mock
    result = await transport.send_message(URL, OutgoingMessage("body", {}))
    assert result.sequence_number is None
    mock.assert_awaited_once_with(QueueUrl=URL, MessageBody="body")


async def test_send_message_batch_shape(transport: AiobotocoreTransport) -> None:
    sqs: Any = transport._sqs
    mock = AsyncMock(
        return_value={
            "Successful": [{"Id": "0", "MessageId": "m0"}],
            "Failed": [{"Id": "1", "Code": "Bad", "Message": "no", "SenderFault": True}],
        }
    )
    sqs.send_message_batch = mock
    result = await transport.send_message_batch(
        URL,
        [
            OutgoingBatchEntry("0", OutgoingMessage("a", ATTRS, group_id="g")),
            OutgoingBatchEntry("1", OutgoingMessage("b", {})),
        ],
    )
    assert result.ok == {"0": "m0"}
    assert [(f.id, f.code, f.message) for f in result.failed] == [("1", "Bad", "no")]
    mock.assert_awaited_once_with(
        QueueUrl=URL,
        Entries=[
            {
                "Id": "0",
                "MessageBody": "a",
                "MessageAttributes": WIRE,
                "MessageGroupId": "g",
            },
            {"Id": "1", "MessageBody": "b"},
        ],
    )


async def test_receive_shape_and_parse(transport: AiobotocoreTransport) -> None:
    sqs: Any = transport._sqs
    mock = AsyncMock(
        return_value={
            "Messages": [
                {
                    "MessageId": "m1",
                    "ReceiptHandle": "rh",
                    "Body": "hi",
                    "MessageAttributes": WIRE,
                    "Attributes": {
                        "ApproximateReceiveCount": "3",
                        "MessageGroupId": "g",
                        "SentTimestamp": "1700000000123",
                    },
                },
                {"MessageId": "m2", "ReceiptHandle": "r2", "Body": "x"},
            ]
        }
    )
    sqs.receive_message = mock
    got = await transport.receive_message(URL, max_messages=5, wait_time=2)
    mock.assert_awaited_once_with(
        QueueUrl=URL,
        MaxNumberOfMessages=5,
        WaitTimeSeconds=2,
        MessageAttributeNames=["All"],
        MessageSystemAttributeNames=[
            "ApproximateReceiveCount",
            "MessageGroupId",
            "SentTimestamp",
        ],
    )
    first, second = got
    assert (first.message_id, first.receipt_handle, first.body) == ("m1", "rh", "hi")
    assert dict(first.attributes) == ATTRS
    assert (first.receive_count, first.group_id, first.sent_timestamp_ms) == (
        3,
        "g",
        1700000000123,
    )
    assert second.attributes == {}
    assert second.group_id is None


async def test_receive_empty_poll_omits_messages(
    transport: AiobotocoreTransport,
) -> None:
    sqs: Any = transport._sqs
    sqs.receive_message = AsyncMock(return_value={})
    assert await transport.receive_message(URL, max_messages=1, wait_time=0) == []


async def test_receive_with_visibility(transport: AiobotocoreTransport) -> None:
    sqs: Any = transport._sqs
    mock = AsyncMock(return_value={})
    sqs.receive_message = mock
    await transport.receive_message(
        URL, max_messages=1, wait_time=0, visibility_timeout=0
    )
    assert mock.call_args.kwargs["VisibilityTimeout"] == 0


async def test_custom_attribute_data_types(transport: AiobotocoreTransport) -> None:
    sqs: Any = transport._sqs
    sqs.receive_message = AsyncMock(
        return_value={
            "Messages": [
                {
                    "MessageId": "m",
                    "ReceiptHandle": "r",
                    "Body": "b",
                    "MessageAttributes": {
                        "a": {"DataType": "Number.int", "StringValue": "1"},
                        "b": {"DataType": "String.json", "StringValue": "{}"},
                        "c": {"DataType": "Binary.png", "BinaryValue": b"\x89"},
                    },
                }
            ]
        }
    )
    (got,) = await transport.receive_message(URL, max_messages=1, wait_time=0)
    assert dict(got.attributes) == {
        "a": ("1", "Number"),
        "b": ("{}", "String"),
        "c": (b"\x89", "Binary"),
    }


async def test_settle_shapes(transport: AiobotocoreTransport) -> None:
    sqs: Any = transport._sqs
    delete = AsyncMock(
        return_value={
            "Successful": [{"Id": "0"}],
            "Failed": [
                {"Id": "1", "Code": "ReceiptHandleIsInvalid", "SenderFault": True}
            ],
        }
    )
    change = AsyncMock(return_value={"Successful": [{"Id": "0"}]})
    sqs.delete_message_batch = delete
    sqs.change_message_visibility_batch = change
    result = await transport.delete_message_batch(
        URL, [SettleEntry("0", "r0"), SettleEntry("1", "r1")]
    )
    assert result.ok == {"0": ""}
    (failure,) = result.failed
    assert (failure.id, failure.code, failure.message) == (
        "1",
        "ReceiptHandleIsInvalid",
        "",
    )
    delete.assert_awaited_once_with(
        QueueUrl=URL,
        Entries=[{"Id": "0", "ReceiptHandle": "r0"}, {"Id": "1", "ReceiptHandle": "r1"}],
    )
    await transport.change_visibility_batch(URL, [SettleEntry("0", "r0", 5)])
    change.assert_awaited_once_with(
        QueueUrl=URL,
        Entries=[{"Id": "0", "ReceiptHandle": "r0", "VisibilityTimeout": 5}],
    )


async def test_queue_management_shapes(transport: AiobotocoreTransport) -> None:
    sqs: Any = transport._sqs
    sqs = transport._sqs
    sqs.get_queue_url = AsyncMock(return_value={"QueueUrl": URL})
    sqs.create_queue = AsyncMock(return_value={"QueueUrl": URL})
    sqs.get_queue_attributes = AsyncMock(return_value={})
    sqs.set_queue_attributes = AsyncMock(return_value={})

    assert await transport.get_queue_url("q") == URL
    sqs.get_queue_url.assert_awaited_with(QueueName="q")
    await transport.get_queue_url("q", "123")
    sqs.get_queue_url.assert_awaited_with(QueueName="q", QueueOwnerAWSAccountId="123")

    assert await transport.create_queue("q", {}) == URL
    sqs.create_queue.assert_awaited_with(QueueName="q")
    await transport.create_queue("q", {"VisibilityTimeout": "5"})
    sqs.create_queue.assert_awaited_with(
        QueueName="q", Attributes={"VisibilityTimeout": "5"}
    )

    assert await transport.get_queue_attributes(URL, ["QueueArn"]) == {}
    sqs.get_queue_attributes.assert_awaited_with(
        QueueUrl=URL, AttributeNames=["QueueArn"]
    )
    await transport.set_queue_attributes(URL, {"a": "b"})
    sqs.set_queue_attributes.assert_awaited_with(QueueUrl=URL, Attributes={"a": "b"})


async def test_topic_shapes(transport: AiobotocoreTransport) -> None:
    sns: Any = transport._sns
    sns = transport._sns
    sns.create_topic = AsyncMock(return_value={"TopicArn": ARN})
    sns.subscribe = AsyncMock(return_value={"SubscriptionArn": ARN + ":sub"})
    sns.publish = AsyncMock(return_value={"MessageId": "p1", "SequenceNumber": "9"})
    sns.publish_batch = AsyncMock(
        return_value={
            "Successful": [{"Id": "0", "MessageId": "p0"}],
            "Failed": [{"Id": "1", "Code": "Bad", "Message": "no", "SenderFault": True}],
        }
    )

    assert await transport.create_topic("t", {}) == ARN
    sns.create_topic.assert_awaited_with(Name="t")
    await transport.create_topic("t", {"FifoTopic": "true"})
    sns.create_topic.assert_awaited_with(Name="t", Attributes={"FifoTopic": "true"})

    assert (
        await transport.subscribe_queue(ARN, "arn:q", {"RawMessageDelivery": "true"})
        == ARN + ":sub"
    )
    sns.subscribe.assert_awaited_with(
        TopicArn=ARN,
        Protocol="sqs",
        Endpoint="arn:q",
        Attributes={"RawMessageDelivery": "true"},
        ReturnSubscriptionArn=True,
    )
    # no attributes: the key is not sent
    await transport.subscribe_queue(ARN, "arn:q", {})
    sns.subscribe.assert_awaited_with(
        TopicArn=ARN, Protocol="sqs", Endpoint="arn:q", ReturnSubscriptionArn=True
    )

    sns.get_subscription_attributes = AsyncMock(
        return_value={"Attributes": {"FilterPolicy": "{}"}}
    )
    sns.set_subscription_attributes = AsyncMock(return_value={})
    assert await transport.get_subscription_attributes("s") == {"FilterPolicy": "{}"}
    sns.get_subscription_attributes.assert_awaited_with(SubscriptionArn="s")
    await transport.set_subscription_attribute("s", "FilterPolicy", "{}")
    sns.set_subscription_attributes.assert_awaited_with(
        SubscriptionArn="s", AttributeName="FilterPolicy", AttributeValue="{}"
    )
    sns.get_subscription_attributes = AsyncMock(return_value={})
    assert await transport.get_subscription_attributes("s") == {}

    sent = await transport.publish(ARN, OutgoingMessage("b", ATTRS, group_id="g"))
    assert (sent.message_id, sent.sequence_number) == ("p1", "9")
    sns.publish.assert_awaited_with(
        TopicArn=ARN, Message="b", MessageAttributes=WIRE, MessageGroupId="g"
    )
    await transport.publish(ARN, OutgoingMessage("b", {}, deduplication_id="d"))
    sns.publish.assert_awaited_with(TopicArn=ARN, Message="b", MessageDeduplicationId="d")

    result = await transport.publish_batch(
        ARN,
        [
            OutgoingBatchEntry("0", OutgoingMessage("a", {}, group_id="g")),
            OutgoingBatchEntry("1", OutgoingMessage("b", {})),
        ],
    )
    assert result.ok == {"0": "p0"}
    assert [f.code for f in result.failed] == ["Bad"]
    sns.publish_batch.assert_awaited_with(
        TopicArn=ARN,
        PublishBatchRequestEntries=[
            {"Id": "0", "Message": "a", "MessageGroupId": "g"},
            {"Id": "1", "Message": "b"},
        ],
    )


async def test_list_topics_follows_tokens(transport: AiobotocoreTransport) -> None:
    sns: Any = transport._sns
    pages = [
        {"Topics": [{"TopicArn": "a"}, {"TopicArn": "b"}], "NextToken": "n1"},
        {"Topics": [{"TopicArn": "c"}]},
        {},
    ]
    mock = AsyncMock(side_effect=pages[:2])
    sns.list_topics = mock
    assert [a async for a in transport.list_topic_arns()] == ["a", "b", "c"]
    assert [c.kwargs for c in mock.await_args_list] == [{}, {"NextToken": "n1"}]

    sns.list_topics = AsyncMock(return_value=pages[2])
    assert [a async for a in transport.list_topic_arns()] == []


# missing extra --------------------------------------------------------------------------------


async def test_missing_extra_message(monkeypatch: pytest.MonkeyPatch) -> None:
    import faststream_sqs_sns._transport.aiobotocore as module  # ruff: ignore[import-outside-top-level]

    # a None entry in sys.modules makes `import aiobotocore` raise ImportError; the module is
    # loaded under another name so the real one stays imported for the other tests
    monkeypatch.setitem(sys.modules, "aiobotocore", None)
    monkeypatch.setitem(sys.modules, "aiobotocore.session", None)
    spec = importlib.util.spec_from_file_location("_no_extra", Path(module.__file__))
    assert spec
    assert spec.loader
    fresh = importlib.util.module_from_spec(spec)
    with pytest.raises(ImportError) as e:
        spec.loader.exec_module(fresh)
    assert str(e.value) == (
        'AiobotocoreSqsBroker needs the "aiobotocore" extra: '
        'pip install "faststream-sqs-sns[aiobotocore]"'
    )
    assert isinstance(e.value.__cause__, ImportError)
