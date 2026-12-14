"""The capo adapter: ``Transport`` over ``capo_sqs`` and ``capo_sns`` on ``zapros``."""

from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any, NoReturn, cast

try:
    import zapros
    from capo_sns import (
        AsyncSNSClient,
        errors as sns_errors,
    )
    from capo_sqs import (
        AsyncSQSClient,
        errors as sqs_errors,
    )
    from capo_sqs._services._aws_config import load_aws_settings
except ImportError as e:
    msg = 'CapoSqsBroker needs the "capo" extra: pip install "faststream-sqs-sns[capo]"'
    raise ImportError(msg) from e

from faststream_sqs_sns._transport import (
    Attribute,
    AttributeType,
    BatchResult,
    ConnectionSettings,
    OutgoingBatchEntry,
    OutgoingMessage,
    ReceivedMessage,
    SendResult,
    SettleEntry,
)
from faststream_sqs_sns.exceptions import (
    BatchFailure,
    InvalidReceiptError,
    QueueNotFoundError,
    ServiceUnavailableError,
    SqsError,
    SqsServiceError,
    ThrottledError,
    TopicNotFoundError,
)

__all__ = ("CapoTransport",)

# SNS needs far fewer connections than the consume path of SQS: it only publishes.
_SNS_POOL = 10

_SYSTEM_ATTRIBUTES = ["ApproximateReceiveCount", "MessageGroupId", "SentTimestamp"]
_ALL = ["All"]

_SQS_THROTTLED = (sqs_errors.RequestThrottled, sqs_errors.KmsThrottled)
_SQS_INVALID_RECEIPT = (sqs_errors.ReceiptHandleIsInvalid, sqs_errors.MessageNotInflight)
_SNS_THROTTLED = (sns_errors.ThrottledException, sns_errors.KMSThrottlingException)
# ReadError and WriteError are a connection that broke mid-call: the same class of failure
# as a refused connection for a caller deciding whether to retry.
_NETWORK = (
    zapros.ConnectionError,
    zapros.TimeoutError,
    zapros.ReadError,
    zapros.WriteError,
)

# The catch tuples of each client: its own service errors plus the network errors.
_SQS_CAUGHT = (sqs_errors.ServiceError, *_NETWORK)
_SNS_CAUGHT = (sns_errors.ServiceError, *_NETWORK)


def _map_sqs(e: Exception) -> SqsError:
    if isinstance(e, sqs_errors.QueueDoesNotExist):
        return QueueNotFoundError(str(e))
    if isinstance(e, _SQS_THROTTLED):
        return ThrottledError(str(e))
    if isinstance(e, _SQS_INVALID_RECEIPT):
        return InvalidReceiptError(str(e))
    if isinstance(e, sqs_errors.ServiceError):
        return SqsServiceError(str(e), code=e.code or "", retryable=e.is_retryable)
    return ServiceUnavailableError(str(e))


def _map_sns(e: Exception) -> SqsError:
    if isinstance(e, sns_errors.NotFoundException):
        return TopicNotFoundError(str(e))
    if isinstance(e, _SNS_THROTTLED):
        return ThrottledError(str(e))
    if isinstance(e, sns_errors.ServiceError):
        return SqsServiceError(str(e), code=e.code or "", retryable=e.is_retryable)
    return ServiceUnavailableError(str(e))


def _raise_sqs(e: Exception) -> NoReturn:
    raise _map_sqs(e) from e


def _raise_sns(e: Exception) -> NoReturn:
    raise _map_sns(e) from e


def _to_wire(attributes: Mapping[str, Attribute]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, (value, data_type) in attributes.items():
        if data_type == "Binary":
            out[key] = {"data_type": data_type, "binary_value": value}
        else:
            out[key] = {"data_type": data_type, "string_value": value}
    return out


def _from_wire(wire: Mapping[str, Any]) -> dict[str, Attribute]:
    out: dict[str, Attribute] = {}
    for key, attr in wire.items():
        data_type: str = attr["data_type"]
        # A custom type label (``String.json``) keeps its base type; the label is not part
        # of the public ``Attribute``.
        base: AttributeType = data_type.partition(".")[0]  # type: ignore[assignment]
        if base == "Binary":
            out[key] = (attr.get("binary_value", b""), base)
        else:
            out[key] = (attr.get("string_value", ""), base)
    return out


def _sqs_entry(entry: OutgoingBatchEntry) -> dict[str, Any]:
    message = entry.message
    wire: dict[str, Any] = {"id": entry.id, "message_body": message.body}
    if message.attributes:
        wire["message_attributes"] = _to_wire(message.attributes)
    if message.group_id is not None:
        wire["message_group_id"] = message.group_id
    if message.deduplication_id is not None:
        wire["message_deduplication_id"] = message.deduplication_id
    if message.delay:
        wire["delay_seconds"] = message.delay
    return wire


def _sns_entry(entry: OutgoingBatchEntry) -> dict[str, Any]:
    message = entry.message
    wire: dict[str, Any] = {"id": entry.id, "message": message.body}
    if message.attributes:
        wire["message_attributes"] = _to_wire(message.attributes)
    if message.group_id is not None:
        wire["message_group_id"] = message.group_id
    if message.deduplication_id is not None:
        wire["message_deduplication_id"] = message.deduplication_id
    return wire


def _batch_result(output: Mapping[str, Any], *, with_message_id: bool) -> BatchResult:
    ok = {
        e["id"]: (e.get("message_id", "") if with_message_id else "")
        for e in output.get("successful") or ()
    }
    failed = [
        BatchFailure(e["id"], e.get("code", ""), e.get("message", ""))
        for e in output.get("failed") or ()
    ]
    return BatchResult(ok, failed)


# One method per call of the ``Transport`` protocol: the count is the protocol's.
class CapoTransport:  # ruff: ignore[too-many-public-methods]
    """``Transport`` over capo-sqs and capo-sns.

    The constructor records configuration only; ``open()`` builds and enters both clients.
    """

    def __init__(
        self,
        settings: ConnectionSettings,
        *,
        credentials_provider: Any = None,
        retry_mode: str | None = None,
        retry_max_attempts: int | None = None,
    ) -> None:
        self._settings = settings
        self._credentials_provider = credentials_provider
        self._retry_mode = retry_mode
        self._retry_max_attempts = retry_max_attempts
        self._sqs: AsyncSQSClient | None = None
        self._sns: AsyncSNSClient | None = None

    @property
    def region(self) -> str:
        if self._settings.region is not None:
            return self._settings.region
        # Without an explicit region capo reads the environment and the shared profile on
        # every call; ask it the same way so the answer matches what the requests use.
        return load_aws_settings().region or ""

    @property
    def read_timeout(self) -> float:
        return self._settings.read_timeout

    def _client_kwargs(self) -> dict[str, Any]:
        s = self._settings
        kwargs: dict[str, Any] = {
            "region": s.region,
            "endpoint": s.endpoint_url,
            "retry_mode": self._retry_mode,
            "retry_max_attempts": self._retry_max_attempts,
        }
        if self._credentials_provider is not None:
            # The provider wins over static credentials; capo would only warn about both.
            kwargs["credentials_provider"] = self._credentials_provider
        elif s.credentials is not None:
            credentials: dict[str, Any] = {
                "access_key": s.credentials.access_key_id,
                "secret_key": s.credentials.secret_access_key,
            }
            if s.credentials.session_token is not None:
                credentials["session_token"] = s.credentials.session_token
            kwargs["credentials"] = credentials
        return kwargs

    def _handler(self, pool: int) -> zapros.AsyncStdNetworkHandler:
        # zapros has no timeouts and an unbounded pool unless the handler says otherwise.
        return zapros.AsyncStdNetworkHandler(
            connect_timeout=self._settings.connect_timeout,
            read_timeout=self._settings.read_timeout,
            http1={"max_connections_per_host": pool},
        )

    async def open(self) -> None:
        if self._sqs is not None:
            return
        kwargs = self._client_kwargs()
        sqs = AsyncSQSClient(
            http_handler=self._handler(self._settings.max_connections), **kwargs
        )
        sns = AsyncSNSClient(http_handler=self._handler(_SNS_POOL), **kwargs)
        await sqs.__aenter__()
        try:
            await sns.__aenter__()
        except BaseException:
            await sqs.__aexit__(None, None, None)
            raise
        self._sqs = sqs
        self._sns = sns

    async def close(self) -> None:
        sqs, sns = self._sqs, self._sns
        self._sqs = self._sns = None
        try:
            if sqs is not None:
                await sqs.__aexit__(None, None, None)
        finally:
            if sns is not None:
                await sns.__aexit__(None, None, None)

    def _q(self) -> AsyncSQSClient:
        if self._sqs is None:
            msg = "the transport is not open"
            raise RuntimeError(msg)
        return self._sqs

    def _t(self) -> AsyncSNSClient:
        if self._sns is None:
            msg = "the transport is not open"
            raise RuntimeError(msg)
        return self._sns

    async def get_queue_url(self, name: str, owner_account_id: str | None = None) -> str:
        kwargs: dict[str, Any] = {}
        if owner_account_id is not None:
            kwargs["queue_owner_aws_account_id"] = owner_account_id
        try:
            out = await self._q().get_queue_url(name, **kwargs)
        except _SQS_CAUGHT as e:
            _raise_sqs(e)
        return out.get("queue_url", "")

    async def get_queue_attributes(
        self, url: str, names: Sequence[str]
    ) -> dict[str, str]:
        try:
            out = await self._q().get_queue_attributes(
                url,
                attribute_names=cast("Any", list(names)),
            )
        except _SQS_CAUGHT as e:
            _raise_sqs(e)
        return cast("dict[str, str]", dict(out.get("attributes") or {}))

    async def create_queue(self, name: str, attributes: Mapping[str, str]) -> str:
        kwargs: dict[str, Any] = {}
        if attributes:
            kwargs["attributes"] = dict(attributes)
        try:
            out = await self._q().create_queue(name, **kwargs)
        except _SQS_CAUGHT as e:
            _raise_sqs(e)
        return out.get("queue_url", "")

    async def set_queue_attributes(self, url: str, attributes: Mapping[str, str]) -> None:
        try:
            await self._q().set_queue_attributes(url, cast("Any", dict(attributes)))
        except _SQS_CAUGHT as e:
            _raise_sqs(e)

    async def send_message(self, url: str, message: OutgoingMessage) -> SendResult:
        kwargs: dict[str, Any] = {}
        if message.attributes:
            kwargs["message_attributes"] = _to_wire(message.attributes)
        if message.group_id is not None:
            kwargs["message_group_id"] = message.group_id
        if message.deduplication_id is not None:
            kwargs["message_deduplication_id"] = message.deduplication_id
        if message.delay:
            kwargs["delay_seconds"] = message.delay
        try:
            out = await self._q().send_message(url, message.body, **kwargs)
        except _SQS_CAUGHT as e:
            _raise_sqs(e)
        return SendResult(out.get("message_id", ""), out.get("sequence_number"))

    async def send_message_batch(
        self, url: str, entries: Sequence[OutgoingBatchEntry]
    ) -> BatchResult:
        try:
            out = await self._q().send_message_batch(
                url, cast("Any", [_sqs_entry(e) for e in entries])
            )
        except _SQS_CAUGHT as e:
            _raise_sqs(e)
        return _batch_result(out, with_message_id=True)

    async def receive_message(
        self,
        url: str,
        *,
        max_messages: int,
        wait_time: int,
        visibility_timeout: int | None = None,
    ) -> list[ReceivedMessage]:
        kwargs: dict[str, Any] = {}
        if visibility_timeout is not None:
            kwargs["visibility_timeout"] = visibility_timeout
        try:
            out = await self._q().receive_message(
                url,
                max_number_of_messages=max_messages,
                wait_time_seconds=wait_time,
                message_attribute_names=_ALL,
                message_system_attribute_names=_SYSTEM_ATTRIBUTES,  # type: ignore[arg-type]
                **kwargs,
            )
        except _SQS_CAUGHT as e:
            _raise_sqs(e)
        result: list[ReceivedMessage] = []
        for m in out.get("messages") or ():
            system = m.get("attributes") or {}
            wire = m.get("message_attributes")
            result.append(
                ReceivedMessage(
                    message_id=m.get("message_id", ""),
                    receipt_handle=m.get("receipt_handle", ""),
                    body=m.get("body", ""),
                    attributes=_from_wire(wire) if wire else {},
                    receive_count=int(system.get("ApproximateReceiveCount", 1)),
                    group_id=system.get("MessageGroupId"),
                    sent_timestamp_ms=int(system.get("SentTimestamp", 0)),
                )
            )
        return result

    async def delete_message_batch(
        self, url: str, entries: Sequence[SettleEntry]
    ) -> BatchResult:
        try:
            out = await self._q().delete_message_batch(
                url,
                [{"id": e.id, "receipt_handle": e.receipt_handle} for e in entries],
            )
        except _SQS_CAUGHT as e:
            _raise_sqs(e)
        return _batch_result(out, with_message_id=False)

    async def change_visibility_batch(
        self, url: str, entries: Sequence[SettleEntry]
    ) -> BatchResult:
        try:
            out = await self._q().change_message_visibility_batch(
                url,
                [
                    {
                        "id": e.id,
                        "receipt_handle": e.receipt_handle,
                        "visibility_timeout": e.visibility or 0,
                    }
                    for e in entries
                ],
            )
        except _SQS_CAUGHT as e:
            _raise_sqs(e)
        return _batch_result(out, with_message_id=False)

    async def create_topic(self, name: str, attributes: Mapping[str, str]) -> str:
        kwargs: dict[str, Any] = {}
        if attributes:
            kwargs["attributes"] = dict(attributes)
        try:
            out = await self._t().create_topic(name, **kwargs)
        except _SNS_CAUGHT as e:
            _raise_sns(e)
        return out.get("topic_arn", "")

    async def list_topic_arns(self) -> AsyncIterator[str]:
        try:
            async for topic in self._t().iter_list_topics():
                arn = topic.get("topic_arn")
                if arn:
                    yield arn
        except _SNS_CAUGHT as e:
            _raise_sns(e)

    async def subscribe_queue(
        self, topic_arn: str, queue_arn: str, attributes: Mapping[str, str]
    ) -> str:
        kwargs: dict[str, Any] = {}
        if attributes:
            kwargs["attributes"] = dict(attributes)
        try:
            out = await self._t().subscribe(
                topic_arn,
                "sqs",
                endpoint=queue_arn,
                return_subscription_arn=True,
                **kwargs,
            )
        except _SNS_CAUGHT as e:
            _raise_sns(e)
        return out.get("subscription_arn", "")

    async def get_subscription_attributes(self, subscription_arn: str) -> dict[str, str]:
        try:
            out = await self._t().get_subscription_attributes(subscription_arn)
        except _SNS_CAUGHT as e:
            _raise_sns(e)
        return dict(out.get("attributes") or {})

    async def set_subscription_attribute(
        self, subscription_arn: str, name: str, value: str
    ) -> None:
        try:
            await self._t().set_subscription_attributes(
                subscription_arn, name, attribute_value=value
            )
        except _SNS_CAUGHT as e:
            _raise_sns(e)

    async def publish(self, topic_arn: str, message: OutgoingMessage) -> SendResult:
        kwargs: dict[str, Any] = {}
        if message.attributes:
            kwargs["message_attributes"] = _to_wire(message.attributes)
        if message.group_id is not None:
            kwargs["message_group_id"] = message.group_id
        if message.deduplication_id is not None:
            kwargs["message_deduplication_id"] = message.deduplication_id
        try:
            out = await self._t().publish(message.body, topic_arn=topic_arn, **kwargs)
        except _SNS_CAUGHT as e:
            _raise_sns(e)
        return SendResult(out.get("message_id", ""), out.get("sequence_number"))

    async def publish_batch(
        self, topic_arn: str, entries: Sequence[OutgoingBatchEntry]
    ) -> BatchResult:
        try:
            out = await self._t().publish_batch(
                topic_arn, cast("Any", [_sns_entry(e) for e in entries])
            )
        except _SNS_CAUGHT as e:
            _raise_sns(e)
        return _batch_result(out, with_message_id=True)
