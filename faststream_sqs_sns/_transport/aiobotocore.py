"""The ``Transport`` over aiobotocore: one SQS client and one SNS client.

Every botocore exception is mapped by class into ``faststream_sqs_sns.exceptions``; the error
code string is read only to fill ``SqsServiceError.code``, never to decide which error to raise.
"""

from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import AsyncExitStack
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, cast

try:
    from aiobotocore.session import get_session
    from botocore.config import Config
    from botocore.exceptions import (
        ClientError,
        ConnectionClosedError,
        ConnectionError as BotoConnectionError,
        ReadTimeoutError,
    )
except ImportError as e:
    msg = (
        'AiobotocoreSqsBroker needs the "aiobotocore" extra: '
        'pip install "faststream-sqs-sns[aiobotocore]"'
    )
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

if TYPE_CHECKING:
    from aiobotocore.session import AioSession
    from types_aiobotocore_sns import SNSClient
    from types_aiobotocore_sqs import SQSClient

__all__ = ("AiobotocoreTransport",)

_SNS_POOL = 10
_RAISED = (ClientError, BotoConnectionError, ReadTimeoutError, ConnectionClosedError)
# botocore raises ReadTimeoutError and ConnectionClosedError outside its ConnectionError family
_NETWORK = (BotoConnectionError, ReadTimeoutError, ConnectionClosedError)
_NO_ATTRIBUTES: Mapping[str, Attribute] = MappingProxyType({})
_RECEIVE_SYSTEM_ATTRIBUTES = [
    "ApproximateReceiveCount",
    "MessageGroupId",
    "SentTimestamp",
]


def _wire_attributes(attributes: Mapping[str, Attribute]) -> dict[str, dict[str, Any]]:
    wire: dict[str, dict[str, Any]] = {}
    for name, (value, data_type) in attributes.items():
        if data_type == "Binary":
            wire[name] = {"DataType": data_type, "BinaryValue": value}
        else:
            wire[name] = {"DataType": data_type, "StringValue": value}
    return wire


def _parse_attributes(wire: Mapping[str, Mapping[str, Any]]) -> dict[str, Attribute]:
    parsed: dict[str, Attribute] = {}
    for name, value in wire.items():
        data_type: str = value["DataType"]
        # custom types such as "Number.int" carry a label after the base type
        if data_type.startswith("Binary"):
            parsed[name] = (value["BinaryValue"], "Binary")
        else:
            base: AttributeType = "Number" if data_type.startswith("Number") else "String"
            parsed[name] = (value["StringValue"], base)
    return parsed


def _fill_message(request: dict[str, Any], message: OutgoingMessage) -> None:
    # absent keys are left out: the service rejects an explicit None
    if message.attributes:
        request["MessageAttributes"] = _wire_attributes(message.attributes)
    if message.group_id is not None:
        request["MessageGroupId"] = message.group_id
    if message.deduplication_id is not None:
        request["MessageDeduplicationId"] = message.deduplication_id


def _batch_result(output: Mapping[str, Any]) -> BatchResult:
    ok = {e["Id"]: e.get("MessageId", "") for e in output.get("Successful") or ()}
    failed = [
        BatchFailure(e["Id"], e.get("Code", ""), e.get("Message", ""))
        for e in output.get("Failed") or ()
    ]
    return BatchResult(ok, failed)


def _map_common(exc: Exception) -> SqsError | None:
    if isinstance(exc, _NETWORK):
        return ServiceUnavailableError(str(exc))
    return None


def _service_error(exc: ClientError) -> SqsServiceError:
    response = exc.response
    status = response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
    error = response.get("Error", {})
    return SqsServiceError(
        error.get("Message", "") or str(exc),
        # SQS speaks JSON with query-compatible codes: botocore puts the legacy query code in
        # `Code` and the JSON protocol's own in `QueryErrorCode`. The JSON one is what capo
        # reports, so both backends give one code for one failure.
        code=error.get("QueryErrorCode") or error.get("Code", ""),
        retryable=status == 429 or status >= 500,
    )


# One method per call of the ``Transport`` protocol: the count is the protocol's.
class AiobotocoreTransport:  # ruff: ignore[too-many-public-methods]
    """``Transport`` over aiobotocore clients; the constructor does no I/O."""

    _sqs: "SQSClient"
    _sns: "SNSClient"

    def __init__(
        self,
        settings: ConnectionSettings,
        *,
        session: "AioSession | None" = None,
        config: "Config | None" = None,
    ) -> None:
        self._settings = settings
        self._session = session
        sqs_config = Config(
            connect_timeout=settings.connect_timeout,
            read_timeout=settings.read_timeout,
            max_pool_connections=settings.max_connections,
        )
        sns_config = Config(
            connect_timeout=settings.connect_timeout,
            read_timeout=settings.read_timeout,
            max_pool_connections=_SNS_POOL,
        )
        # the user's configuration wins over the broker's defaults
        self._sqs_config = sqs_config.merge(config) if config is not None else sqs_config
        self._sns_config = sns_config.merge(config) if config is not None else sns_config
        self._stack: AsyncExitStack | None = None
        self._sqs_modeled: tuple[tuple[type[ClientError], ...], ...] = ()
        self._sns_modeled: tuple[tuple[type[ClientError], ...], ...] = ()

    @property
    def region(self) -> str:
        if self._stack is None:
            msg = "The region is known after open()"
            raise RuntimeError(msg)
        return cast("str", self._sqs.meta.region_name)

    @property
    def read_timeout(self) -> float:
        return cast("float", self._sqs_config.read_timeout)

    async def open(self) -> None:
        if self._stack is not None:
            return
        session = self._session
        if session is None:
            session = get_session()
        settings = self._settings
        # absent values stay out so botocore's default chain resolves them
        options: dict[str, Any] = {}
        if settings.region is not None:
            options["region_name"] = settings.region
        if settings.endpoint_url is not None:
            options["endpoint_url"] = settings.endpoint_url
        if settings.credentials is not None:
            options["aws_access_key_id"] = settings.credentials.access_key_id
            options["aws_secret_access_key"] = settings.credentials.secret_access_key
            if settings.credentials.session_token is not None:
                options["aws_session_token"] = settings.credentials.session_token
        stack = AsyncExitStack()
        try:
            sqs = await stack.enter_async_context(
                session.create_client("sqs", config=self._sqs_config, **options)
            )
            sns = await stack.enter_async_context(
                session.create_client("sns", config=self._sns_config, **options)
            )
        except BaseException:
            await stack.aclose()
            raise
        self._sqs = cast("SQSClient", sqs)
        self._sns = cast("SNSClient", sns)
        exceptions = sqs.exceptions
        self._sqs_modeled = (
            (exceptions.QueueDoesNotExist,),
            (exceptions.RequestThrottled, exceptions.KmsThrottled),
            (exceptions.ReceiptHandleIsInvalid, exceptions.MessageNotInflight),
        )
        exceptions = sns.exceptions
        self._sns_modeled = (
            (exceptions.NotFoundException,),
            (exceptions.ThrottledException, exceptions.KMSThrottlingException),
        )
        self._stack = stack

    async def close(self) -> None:
        stack, self._stack = self._stack, None
        if stack is not None:
            await stack.aclose()

    # mapping -------------------------------------------------------------------------------

    def _sqs_error(self, exc: Exception) -> SqsError:
        mapped = _map_common(exc)
        if mapped is not None:
            return mapped
        not_found, throttled, receipt = self._sqs_modeled
        if isinstance(exc, not_found):
            return QueueNotFoundError(str(exc))
        if isinstance(exc, throttled):
            return ThrottledError(str(exc))
        if isinstance(exc, receipt):
            return InvalidReceiptError(str(exc))
        return _service_error(cast("ClientError", exc))

    def _sns_error(self, exc: Exception) -> SqsError:
        mapped = _map_common(exc)
        if mapped is not None:
            return mapped
        not_found, throttled = self._sns_modeled
        if isinstance(exc, not_found):
            return TopicNotFoundError(str(exc))
        if isinstance(exc, throttled):
            return ThrottledError(str(exc))
        return _service_error(cast("ClientError", exc))

    # SQS -----------------------------------------------------------------------------------

    async def get_queue_url(self, name: str, owner_account_id: str | None = None) -> str:
        request: dict[str, Any] = {"QueueName": name}
        if owner_account_id is not None:
            request["QueueOwnerAWSAccountId"] = owner_account_id
        try:
            output = await self._sqs.get_queue_url(**request)
        except _RAISED as e:
            raise self._sqs_error(e) from e
        return output["QueueUrl"]

    async def get_queue_attributes(
        self, url: str, names: Sequence[str]
    ) -> dict[str, str]:
        try:
            output = await self._sqs.get_queue_attributes(
                QueueUrl=url,
                AttributeNames=list(names),  # type: ignore[arg-type]
            )
        except _RAISED as e:
            raise self._sqs_error(e) from e
        return cast("dict[str, str]", output.get("Attributes") or {})

    async def create_queue(self, name: str, attributes: Mapping[str, str]) -> str:
        request: dict[str, Any] = {"QueueName": name}
        if attributes:
            request["Attributes"] = dict(attributes)
        try:
            output = await self._sqs.create_queue(**request)
        except _RAISED as e:
            raise self._sqs_error(e) from e
        return output["QueueUrl"]

    async def set_queue_attributes(self, url: str, attributes: Mapping[str, str]) -> None:
        try:
            await self._sqs.set_queue_attributes(
                QueueUrl=url,
                Attributes=dict(attributes),  # type: ignore[arg-type]
            )
        except _RAISED as e:
            raise self._sqs_error(e) from e

    async def send_message(self, url: str, message: OutgoingMessage) -> SendResult:
        request: dict[str, Any] = {"QueueUrl": url, "MessageBody": message.body}
        _fill_message(request, message)
        if message.delay:
            request["DelaySeconds"] = message.delay
        try:
            output = await self._sqs.send_message(**request)
        except _RAISED as e:
            raise self._sqs_error(e) from e
        return SendResult(output["MessageId"], output.get("SequenceNumber"))

    async def send_message_batch(
        self, url: str, entries: Sequence[OutgoingBatchEntry]
    ) -> BatchResult:
        wire: list[dict[str, Any]] = []
        for entry in entries:
            item: dict[str, Any] = {"Id": entry.id, "MessageBody": entry.message.body}
            _fill_message(item, entry.message)
            if entry.message.delay:
                item["DelaySeconds"] = entry.message.delay
            wire.append(item)
        try:
            output = await self._sqs.send_message_batch(QueueUrl=url, Entries=wire)  # type: ignore[arg-type]
        except _RAISED as e:
            raise self._sqs_error(e) from e
        return _batch_result(output)

    async def receive_message(
        self,
        url: str,
        *,
        max_messages: int,
        wait_time: int,
        visibility_timeout: int | None = None,
    ) -> list[ReceivedMessage]:
        request: dict[str, Any] = {
            "QueueUrl": url,
            "MaxNumberOfMessages": max_messages,
            "WaitTimeSeconds": wait_time,
            "MessageAttributeNames": ["All"],
            "MessageSystemAttributeNames": _RECEIVE_SYSTEM_ATTRIBUTES,
        }
        if visibility_timeout is not None:
            request["VisibilityTimeout"] = visibility_timeout
        try:
            output = await self._sqs.receive_message(**request)
        except _RAISED as e:
            raise self._sqs_error(e) from e
        # the service omits Messages on an empty poll
        raw = output.get("Messages")
        if not raw:
            return []
        received: list[ReceivedMessage] = []
        for m in raw:
            system = m.get("Attributes") or {}
            wire = m.get("MessageAttributes")
            received.append(
                ReceivedMessage(
                    m["MessageId"],
                    m["ReceiptHandle"],
                    m["Body"],
                    _parse_attributes(wire) if wire else _NO_ATTRIBUTES,
                    int(system.get("ApproximateReceiveCount", 0)),
                    system.get("MessageGroupId"),
                    int(system.get("SentTimestamp", 0)),
                )
            )
        return received

    async def delete_message_batch(
        self, url: str, entries: Sequence[SettleEntry]
    ) -> BatchResult:
        wire: list[Any] = [
            {"Id": e.id, "ReceiptHandle": e.receipt_handle} for e in entries
        ]
        try:
            output = await self._sqs.delete_message_batch(QueueUrl=url, Entries=wire)
        except _RAISED as e:
            raise self._sqs_error(e) from e
        return _batch_result(output)

    async def change_visibility_batch(
        self, url: str, entries: Sequence[SettleEntry]
    ) -> BatchResult:
        wire: list[Any] = [
            {
                "Id": e.id,
                "ReceiptHandle": e.receipt_handle,
                "VisibilityTimeout": cast("int", e.visibility),
            }
            for e in entries
        ]
        try:
            output = await self._sqs.change_message_visibility_batch(
                QueueUrl=url, Entries=wire
            )
        except _RAISED as e:
            raise self._sqs_error(e) from e
        return _batch_result(output)

    # SNS -----------------------------------------------------------------------------------

    async def create_topic(self, name: str, attributes: Mapping[str, str]) -> str:
        request: dict[str, Any] = {"Name": name}
        if attributes:
            request["Attributes"] = dict(attributes)
        try:
            output = await self._sns.create_topic(**request)
        except _RAISED as e:
            raise self._sns_error(e) from e
        return output["TopicArn"]

    async def list_topic_arns(self) -> AsyncIterator[str]:
        token: str | None = None
        while True:
            request: dict[str, Any] = {} if token is None else {"NextToken": token}
            try:
                output = await self._sns.list_topics(**request)
            except _RAISED as e:
                raise self._sns_error(e) from e
            for topic in output.get("Topics") or ():
                yield topic["TopicArn"]
            token = output.get("NextToken")
            if not token:
                return

    async def subscribe_queue(
        self, topic_arn: str, queue_arn: str, attributes: Mapping[str, str]
    ) -> str:
        request: dict[str, Any] = {
            "TopicArn": topic_arn,
            "Protocol": "sqs",
            "Endpoint": queue_arn,
            "ReturnSubscriptionArn": True,
        }
        if attributes:
            request["Attributes"] = dict(attributes)
        try:
            output = await self._sns.subscribe(**request)
        except _RAISED as e:
            raise self._sns_error(e) from e
        return output["SubscriptionArn"]

    async def get_subscription_attributes(self, subscription_arn: str) -> dict[str, str]:
        try:
            output = await self._sns.get_subscription_attributes(
                SubscriptionArn=subscription_arn
            )
        except _RAISED as e:
            raise self._sns_error(e) from e
        return dict(output.get("Attributes") or {})

    async def set_subscription_attribute(
        self, subscription_arn: str, name: str, value: str
    ) -> None:
        try:
            await self._sns.set_subscription_attributes(
                SubscriptionArn=subscription_arn, AttributeName=name, AttributeValue=value
            )
        except _RAISED as e:
            raise self._sns_error(e) from e

    async def publish(self, topic_arn: str, message: OutgoingMessage) -> SendResult:
        request: dict[str, Any] = {"TopicArn": topic_arn, "Message": message.body}
        _fill_message(request, message)
        try:
            output = await self._sns.publish(**request)
        except _RAISED as e:
            raise self._sns_error(e) from e
        return SendResult(output["MessageId"], output.get("SequenceNumber"))

    async def publish_batch(
        self, topic_arn: str, entries: Sequence[OutgoingBatchEntry]
    ) -> BatchResult:
        wire: list[dict[str, Any]] = []
        for entry in entries:
            item: dict[str, Any] = {"Id": entry.id, "Message": entry.message.body}
            _fill_message(item, entry.message)
            wire.append(item)
        try:
            output = await self._sns.publish_batch(
                TopicArn=topic_arn,
                PublishBatchRequestEntries=wire,  # type: ignore[arg-type]
            )
        except _RAISED as e:
            raise self._sns_error(e) from e
        return _batch_result(output)
