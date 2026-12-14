"""The capo adapter without a network: error mapping, request shapes, the extra check."""

import importlib.util
import sys
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
import zapros
from capo_sns import errors as sns_errors
from capo_sqs import errors as sqs_errors
from capo_sqs._services._aws_config import load_aws_settings

import faststream_sqs_sns._transport.capo as capo_module
from faststream_sqs_sns._transport import (
    AwsCredentials,
    ConnectionSettings,
    OutgoingBatchEntry,
    OutgoingMessage,
    SettleEntry,
)
from faststream_sqs_sns._transport.capo import CapoTransport
from faststream_sqs_sns.exceptions import (
    InvalidReceiptError,
    QueueNotFoundError,
    ServiceUnavailableError,
    SqsError,
    SqsServiceError,
    ThrottledError,
    TopicNotFoundError,
)

pytestmark = pytest.mark.asyncio

SETTINGS = ConnectionSettings(
    region="eu-west-1",
    endpoint_url="http://localhost:1",
    credentials=AwsCredentials("k", "s"),
)


def service_error(
    cls: Any, base: Any, *, code: str, retryable: bool = False
) -> Exception:
    # The modeled classes need a wire payload to build; the mapping reads only the class
    # and the base attributes, so the payload is skipped.
    error: Any = cls.__new__(cls)
    base.__init__(
        error,
        "client",
        is_throttling_error=False,
        is_retryable=retryable,
        code=code,
        message="boom",
        response=zapros.Response(400),
    )
    assert isinstance(error, Exception)
    return error


@pytest_asyncio.fixture()
async def transport() -> AsyncIterator[CapoTransport]:
    t = CapoTransport(SETTINGS)
    await t.open()
    try:
        yield t
    finally:
        await t.close()


def patch_sqs(t: CapoTransport, method: str, **kwargs: Any) -> AsyncMock:
    mock = AsyncMock(**kwargs)
    setattr(t._sqs, method, mock)
    return mock


def patch_sns(t: CapoTransport, method: str, **kwargs: Any) -> AsyncMock:
    mock = AsyncMock(**kwargs)
    setattr(t._sns, method, mock)
    return mock


SQS_ERRORS: list[tuple[Callable[[], Exception], type[SqsError]]] = [
    (
        lambda: service_error(
            sqs_errors.QueueDoesNotExist, sqs_errors.ServiceError, code="x"
        ),
        QueueNotFoundError,
    ),
    (
        lambda: service_error(
            sqs_errors.RequestThrottled, sqs_errors.ServiceError, code="x"
        ),
        ThrottledError,
    ),
    (
        lambda: service_error(sqs_errors.KmsThrottled, sqs_errors.ServiceError, code="x"),
        ThrottledError,
    ),
    (
        lambda: service_error(
            sqs_errors.ReceiptHandleIsInvalid, sqs_errors.ServiceError, code="x"
        ),
        InvalidReceiptError,
    ),
    (
        lambda: service_error(
            sqs_errors.MessageNotInflight, sqs_errors.ServiceError, code="x"
        ),
        InvalidReceiptError,
    ),
    (lambda: zapros.ConnectionError("down"), ServiceUnavailableError),
    (lambda: zapros.TimeoutError("slow"), ServiceUnavailableError),
    (lambda: zapros.ConnectTimeoutError("slow"), ServiceUnavailableError),
    (lambda: zapros.ReadTimeoutError("slow"), ServiceUnavailableError),
    (lambda: zapros.ReadError("cut"), ServiceUnavailableError),
]

SNS_ERRORS: list[tuple[Callable[[], Exception], type[SqsError]]] = [
    (
        lambda: service_error(
            sns_errors.NotFoundException, sns_errors.ServiceError, code="x"
        ),
        TopicNotFoundError,
    ),
    (
        lambda: service_error(
            sns_errors.ThrottledException, sns_errors.ServiceError, code="x"
        ),
        ThrottledError,
    ),
    (
        lambda: service_error(
            sns_errors.KMSThrottlingException, sns_errors.ServiceError, code="x"
        ),
        ThrottledError,
    ),
    (lambda: zapros.ConnectionError("down"), ServiceUnavailableError),
    (lambda: zapros.ReadTimeoutError("slow"), ServiceUnavailableError),
]


@pytest.mark.parametrize(("make", "expected"), SQS_ERRORS)
async def test_sqs_error_mapping(
    transport: CapoTransport, make: Callable[[], Exception], expected: type[SqsError]
) -> None:
    original = make()
    patch_sqs(transport, "get_queue_url", side_effect=original)
    with pytest.raises(expected) as e:
        await transport.get_queue_url("q")
    assert type(e.value) is expected
    assert e.value.__cause__ is original


@pytest.mark.parametrize(("make", "expected"), SNS_ERRORS)
async def test_sns_error_mapping(
    transport: CapoTransport, make: Callable[[], Exception], expected: type[SqsError]
) -> None:
    original = make()
    patch_sns(transport, "publish", side_effect=original)
    with pytest.raises(expected) as e:
        await transport.publish("arn", OutgoingMessage("x", {}))
    assert type(e.value) is expected
    assert e.value.__cause__ is original


async def test_sqs_error_is_not_mapped_by_the_other_clients_classes(
    transport: CapoTransport,
) -> None:
    # An SNS NotFoundException from the SQS client is a plain service error, not a topic miss.
    original = service_error(
        sns_errors.NotFoundException, sns_errors.ServiceError, code="NotFound"
    )
    patch_sqs(transport, "get_queue_url", side_effect=original)
    with pytest.raises(Exception) as e:  # ruff: ignore[pytest-raises-too-broad]
        await transport.get_queue_url("q")
    assert e.value is original


@pytest.mark.parametrize("retryable", (True, False))
async def test_other_sqs_service_error(transport: CapoTransport, retryable: bool) -> None:
    original = service_error(
        sqs_errors.QueueNameExists,
        sqs_errors.ServiceError,
        code="QueueNameExists",
        retryable=retryable,
    )
    patch_sqs(transport, "create_queue", side_effect=original)
    with pytest.raises(SqsServiceError) as e:
        await transport.create_queue("q", {})
    assert e.value.code == "QueueNameExists"
    assert e.value.retryable is retryable
    assert e.value.__cause__ is original


@pytest.mark.parametrize("retryable", (True, False))
async def test_other_sns_service_error(transport: CapoTransport, retryable: bool) -> None:
    original = service_error(
        sns_errors.AuthorizationErrorException,
        sns_errors.ServiceError,
        code="AuthorizationError",
        retryable=retryable,
    )
    patch_sns(transport, "create_topic", side_effect=original)
    with pytest.raises(SqsServiceError) as e:
        await transport.create_topic("t", {})
    assert e.value.code == "AuthorizationError"
    assert e.value.retryable is retryable
    assert e.value.__cause__ is original


async def test_unknown_error_code_is_a_service_error(transport: CapoTransport) -> None:
    original = sqs_errors.UnknownServiceError(
        code="Weird", message="m", response=zapros.Response(503)
    )
    patch_sqs(transport, "get_queue_url", side_effect=original)
    with pytest.raises(SqsServiceError) as e:
        await transport.get_queue_url("q")
    assert e.value.code == "Weird"
    assert e.value.retryable


async def test_list_topic_arns_maps_errors(transport: CapoTransport) -> None:
    async def broken(**_: Any) -> AsyncIterator[Any]:
        msg = "down"
        raise zapros.ConnectionError(msg)
        yield  # pragma: no cover

    transport._sns.iter_list_topics = broken  # type: ignore[union-attr,method-assign]
    with pytest.raises(ServiceUnavailableError):
        [arn async for arn in transport.list_topic_arns()]


async def test_send_message_omits_absent_keys(transport: CapoTransport) -> None:
    mock = patch_sqs(transport, "send_message", return_value={"message_id": "m1"})
    result = await transport.send_message("url", OutgoingMessage("body", {}))
    mock.assert_awaited_once_with("url", "body")
    assert result.message_id == "m1"
    assert result.sequence_number is None


async def test_send_message_full(transport: CapoTransport) -> None:
    mock = patch_sqs(
        transport,
        "send_message",
        return_value={"message_id": "m1", "sequence_number": "9"},
    )
    result = await transport.send_message(
        "url",
        OutgoingMessage(
            "body",
            {
                "s": ("v", "String"),
                "n": ("1", "Number"),
                "b": (b"\x00\xff", "Binary"),
            },
            group_id="g",
            deduplication_id="d",
            delay=3,
        ),
    )
    mock.assert_awaited_once_with(
        "url",
        "body",
        message_attributes={
            "s": {"data_type": "String", "string_value": "v"},
            "n": {"data_type": "Number", "string_value": "1"},
            "b": {"data_type": "Binary", "binary_value": b"\x00\xff"},
        },
        message_group_id="g",
        message_deduplication_id="d",
        delay_seconds=3,
    )
    assert result.sequence_number == "9"


async def test_get_queue_url_owner(transport: CapoTransport) -> None:
    mock = patch_sqs(transport, "get_queue_url", return_value={"queue_url": "u"})
    assert await transport.get_queue_url("q") == "u"
    mock.assert_awaited_once_with("q")
    mock.reset_mock()
    await transport.get_queue_url("q", "123")
    mock.assert_awaited_once_with("q", queue_owner_aws_account_id="123")


async def test_create_queue_omits_empty_attributes(transport: CapoTransport) -> None:
    mock = patch_sqs(transport, "create_queue", return_value={"queue_url": "u"})
    await transport.create_queue("q", {})
    mock.assert_awaited_once_with("q")
    mock.reset_mock()
    await transport.create_queue("q", {"DelaySeconds": "1"})
    mock.assert_awaited_once_with("q", attributes={"DelaySeconds": "1"})


async def test_batch_entries_and_result(transport: CapoTransport) -> None:
    mock = patch_sqs(
        transport,
        "send_message_batch",
        return_value={
            "successful": [{"id": "a", "message_id": "m-a"}],
            "failed": [
                {"id": "b", "code": "Boom", "message": "bad", "sender_fault": True}
            ],
        },
    )
    result = await transport.send_message_batch(
        "url",
        [
            OutgoingBatchEntry("a", OutgoingMessage("x", {})),
            OutgoingBatchEntry(
                "b", OutgoingMessage("y", {"k": ("v", "String")}, group_id="g", delay=2)
            ),
        ],
    )
    mock.assert_awaited_once_with(
        "url",
        [
            {"id": "a", "message_body": "x"},
            {
                "id": "b",
                "message_body": "y",
                "message_attributes": {"k": {"data_type": "String", "string_value": "v"}},
                "message_group_id": "g",
                "delay_seconds": 2,
            },
        ],
    )
    assert dict(result.ok) == {"a": "m-a"}
    (failure,) = result.failed
    assert (failure.id, failure.code, failure.message) == ("b", "Boom", "bad")


async def test_batch_result_with_absent_lists(transport: CapoTransport) -> None:
    patch_sqs(transport, "delete_message_batch", return_value={})
    result = await transport.delete_message_batch("url", [SettleEntry("0", "h")])
    assert dict(result.ok) == {}
    assert list(result.failed) == []


async def test_settle_entries(transport: CapoTransport) -> None:
    delete = patch_sqs(
        transport, "delete_message_batch", return_value={"successful": [{"id": "0"}]}
    )
    result = await transport.delete_message_batch("url", [SettleEntry("0", "h")])
    delete.assert_awaited_once_with("url", [{"id": "0", "receipt_handle": "h"}])
    assert dict(result.ok) == {"0": ""}

    change = patch_sqs(
        transport, "change_message_visibility_batch", return_value={"successful": []}
    )
    await transport.change_visibility_batch("url", [SettleEntry("1", "h", 0)])
    change.assert_awaited_once_with(
        "url", [{"id": "1", "receipt_handle": "h", "visibility_timeout": 0}]
    )


async def test_receive_request_and_records(transport: CapoTransport) -> None:
    mock = patch_sqs(
        transport,
        "receive_message",
        return_value={
            "messages": [
                {
                    "message_id": "m",
                    "receipt_handle": "r",
                    "body": "b",
                    "attributes": {
                        "ApproximateReceiveCount": "3",
                        "MessageGroupId": "g",
                        "SentTimestamp": "1700000000000",
                    },
                    "message_attributes": {
                        "s": {"data_type": "String", "string_value": "v"},
                        "n": {"data_type": "Number", "string_value": "7"},
                        "j": {"data_type": "String.json", "string_value": "{}"},
                        "b": {"data_type": "Binary", "binary_value": b"\x00\xff"},
                    },
                },
                {"message_id": "bare", "receipt_handle": "r2", "body": ""},
            ]
        },
    )
    got = await transport.receive_message("url", max_messages=5, wait_time=2)
    mock.assert_awaited_once_with(
        "url",
        max_number_of_messages=5,
        wait_time_seconds=2,
        message_attribute_names=["All"],
        message_system_attribute_names=[
            "ApproximateReceiveCount",
            "MessageGroupId",
            "SentTimestamp",
        ],
    )
    first, bare = got
    assert dict(first.attributes) == {
        "s": ("v", "String"),
        "n": ("7", "Number"),
        "j": ("{}", "String"),
        "b": (b"\x00\xff", "Binary"),
    }
    assert (first.receive_count, first.group_id, first.sent_timestamp_ms) == (
        3,
        "g",
        1700000000000,
    )
    assert dict(bare.attributes) == {}
    assert bare.group_id is None
    assert bare.receive_count == 1


async def test_receive_with_visibility_and_empty_poll(transport: CapoTransport) -> None:
    mock = patch_sqs(transport, "receive_message", return_value={})
    assert (
        await transport.receive_message(
            "url", max_messages=1, wait_time=0, visibility_timeout=0
        )
        == []
    )
    assert mock.await_args is not None
    assert mock.await_args.kwargs["visibility_timeout"] == 0


async def test_publish_shapes(transport: CapoTransport) -> None:
    publish = patch_sns(transport, "publish", return_value={"message_id": "m"})
    await transport.publish("arn", OutgoingMessage("body", {}))
    publish.assert_awaited_once_with("body", topic_arn="arn")
    publish.reset_mock()
    await transport.publish(
        "arn",
        OutgoingMessage(
            "body", {"b": (b"\x01", "Binary")}, group_id="g", deduplication_id="d"
        ),
    )
    publish.assert_awaited_once_with(
        "body",
        topic_arn="arn",
        message_attributes={"b": {"data_type": "Binary", "binary_value": b"\x01"}},
        message_group_id="g",
        message_deduplication_id="d",
    )

    batch = patch_sns(
        transport,
        "publish_batch",
        return_value={"successful": [{"id": "0", "message_id": "m0"}]},
    )
    result = await transport.publish_batch(
        "arn", [OutgoingBatchEntry("0", OutgoingMessage("x", {}, delay=5))]
    )
    # SNS has no per-message delay; the key is not sent.
    batch.assert_awaited_once_with("arn", [{"id": "0", "message": "x"}])
    assert dict(result.ok) == {"0": "m0"}


async def test_subscribe_passes_the_attributes(transport: CapoTransport) -> None:
    mock = patch_sns(transport, "subscribe", return_value={"subscription_arn": "sub"})
    assert (
        await transport.subscribe_queue("t", "q", {"RawMessageDelivery": "true"}) == "sub"
    )
    mock.assert_awaited_once_with(
        "t",
        "sqs",
        endpoint="q",
        attributes={"RawMessageDelivery": "true"},
        return_subscription_arn=True,
    )
    # no attributes: the key is not sent
    await transport.subscribe_queue("t", "q", {})
    mock.assert_awaited_with("t", "sqs", endpoint="q", return_subscription_arn=True)


async def test_subscription_attribute_calls(transport: CapoTransport) -> None:
    get = patch_sns(
        transport,
        "get_subscription_attributes",
        return_value={"attributes": {"FilterPolicy": "{}"}},
    )
    put = patch_sns(transport, "set_subscription_attributes", return_value=None)

    assert await transport.get_subscription_attributes("sub") == {"FilterPolicy": "{}"}
    get.assert_awaited_once_with("sub")
    await transport.set_subscription_attribute("sub", "FilterPolicy", "{}")
    put.assert_awaited_once_with("sub", "FilterPolicy", attribute_value="{}")

    # a response without the key reads as no attributes
    get.return_value = {}
    assert await transport.get_subscription_attributes("sub") == {}


async def test_list_topic_arns_skips_entries_without_arn(
    transport: CapoTransport,
) -> None:
    async def topics(**_: Any) -> AsyncIterator[dict[str, str]]:
        yield {"topic_arn": "a"}
        yield {}
        yield {"topic_arn": "b"}

    transport._sns.iter_list_topics = topics  # type: ignore[union-attr,method-assign]
    assert [arn async for arn in transport.list_topic_arns()] == ["a", "b"]


async def test_clients_get_their_own_bounded_handlers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    built: list[dict[str, Any]] = []
    real = zapros.AsyncStdNetworkHandler

    def spy(**kwargs: Any) -> zapros.AsyncStdNetworkHandler:
        built.append(kwargs)
        return real(**kwargs)

    monkeypatch.setattr(zapros, "AsyncStdNetworkHandler", spy)
    t = CapoTransport(
        ConnectionSettings(
            region="eu-west-1",
            credentials=AwsCredentials("k", "s"),
            connect_timeout=1.5,
            read_timeout=7.0,
            max_connections=3,
        ),
        retry_mode="adaptive",
        retry_max_attempts=5,
    )
    assert t.read_timeout == pytest.approx(7.0)
    assert t.region == "eu-west-1"
    await t.open()
    try:
        assert t._sqs is not None
        assert t._sns is not None
        sqs_config = t._sqs._config
        assert sqs_config["retry_mode"] == "adaptive"
        assert sqs_config["retry_max_attempts"] == 5
        assert sqs_config["region"] == "eu-west-1"
        assert [k.get("http1") for k in built] == [
            {"max_connections_per_host": 3},
            {"max_connections_per_host": 10},
        ]
        assert all(k["connect_timeout"] == pytest.approx(1.5) for k in built)
        assert all(k["read_timeout"] == pytest.approx(7.0) for k in built)
    finally:
        await t.close()


async def test_provider_wins_over_credentials() -> None:
    provider = object()  # capo only stores it until the first request
    t = CapoTransport(SETTINGS, credentials_provider=provider)
    kwargs = t._client_kwargs()
    assert kwargs["credentials_provider"] is provider
    assert "credentials" not in kwargs
    assert "credentials_provider" not in CapoTransport(SETTINGS)._client_kwargs()


async def test_region_resolves_from_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    load_aws_settings.cache_clear()
    monkeypatch.setenv("AWS_REGION", "ap-south-1")
    try:
        t = CapoTransport(ConnectionSettings())
        assert t.region == "ap-south-1"
    finally:
        load_aws_settings.cache_clear()


async def test_close_is_idempotent_and_reopenable() -> None:
    t = CapoTransport(SETTINGS)
    await t.close()
    await t.open()
    await t.open()
    await t.close()
    await t.close()


async def test_use_before_open_is_a_programming_error() -> None:
    with pytest.raises(RuntimeError, match="not open"):
        await CapoTransport(SETTINGS).get_queue_url("q")


async def test_missing_extra_message(monkeypatch: pytest.MonkeyPatch) -> None:
    # Load a second copy of the module with capo_sqs unimportable; the real module and
    # everything imported from it stay untouched.
    monkeypatch.setitem(sys.modules, "capo_sqs", None)
    path = Path(capo_module.__file__)
    spec = importlib.util.spec_from_file_location("capo_probe", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    with pytest.raises(ImportError) as e:
        spec.loader.exec_module(module)
    assert str(e.value) == (
        'CapoSqsBroker needs the "capo" extra: pip install "faststream-sqs-sns[capo]"'
    )
    assert isinstance(e.value.__cause__, ImportError)
