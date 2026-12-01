from typing import TYPE_CHECKING, Any

from faststream.opentelemetry import TelemetrySettingsProvider
from faststream.opentelemetry.consts import MESSAGING_DESTINATION_PUBLISH_NAME
from opentelemetry.semconv.trace import SpanAttributes
from typing_extensions import override

from faststream_sqs_sns.message import SqsBatchRawMessage, SqsRawMessage
from faststream_sqs_sns.response import SqsPublishCommand

if TYPE_CHECKING:
    from faststream.message import StreamMessage

__all__ = ("SqsTelemetrySettingsProvider",)

# OpenTelemetry semantic conventions define no FIFO group attribute for SQS, and the system
# value lives in semconv's private `_incubating` package, whose layout changes between
# releases, so the values are kept here.
MESSAGING_SYSTEM = "aws_sqs"
MESSAGING_AWS_SQS_MESSAGE_GROUP_ID = "messaging.aws_sqs.message.group_id"


class SqsTelemetrySettingsProvider(
    TelemetrySettingsProvider[SqsRawMessage | SqsBatchRawMessage, SqsPublishCommand],
):
    """Span attributes for SQS and SNS.

    A delivery is named by its queue, a publish by its queue or topic. A batch delivery
    carries the count of its messages; a batch publish is counted by the middleware from
    the command's bodies.
    """

    __slots__ = ("messaging_system",)

    def __init__(self) -> None:
        self.messaging_system = MESSAGING_SYSTEM

    @override
    def get_consume_attrs_from_message(
        self,
        msg: "StreamMessage[Any]",
    ) -> dict[str, Any]:
        raw: SqsRawMessage | SqsBatchRawMessage = msg.raw_message
        attrs: dict[str, Any] = {
            SpanAttributes.MESSAGING_SYSTEM: self.messaging_system,
            SpanAttributes.MESSAGING_MESSAGE_ID: msg.message_id,
            SpanAttributes.MESSAGING_MESSAGE_CONVERSATION_ID: msg.correlation_id,
            SpanAttributes.MESSAGING_MESSAGE_PAYLOAD_SIZE_BYTES: len(msg.body),
            MESSAGING_DESTINATION_PUBLISH_NAME: raw.queue,
        }
        if isinstance(raw, SqsBatchRawMessage):
            attrs[SpanAttributes.MESSAGING_BATCH_MESSAGE_COUNT] = len(raw.messages)
            # one attribute holds one value: a batch of several groups names none
            groups = {m.message_group_id for m in raw.messages}
            group = groups.pop() if len(groups) == 1 else None
        else:
            group = raw.message_group_id
        if group:
            attrs[MESSAGING_AWS_SQS_MESSAGE_GROUP_ID] = group
        return attrs

    @override
    def get_consume_destination_name(
        self,
        msg: "StreamMessage[Any]",
    ) -> str:
        raw: SqsRawMessage | SqsBatchRawMessage = msg.raw_message
        return raw.queue

    @override
    def get_publish_attrs_from_cmd(
        self,
        cmd: SqsPublishCommand,
    ) -> dict[str, Any]:
        attrs: dict[str, Any] = {
            SpanAttributes.MESSAGING_SYSTEM: self.messaging_system,
            SpanAttributes.MESSAGING_DESTINATION_NAME: cmd.destination,
            SpanAttributes.MESSAGING_MESSAGE_CONVERSATION_ID: cmd.correlation_id,
        }
        if cmd.message_group_id:
            attrs[MESSAGING_AWS_SQS_MESSAGE_GROUP_ID] = cmd.message_group_id
        return attrs

    @override
    def get_publish_destination_name(
        self,
        cmd: SqsPublishCommand,
    ) -> str:
        return cmd.destination
