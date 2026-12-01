from typing import TYPE_CHECKING, Any

from faststream.prometheus import ConsumeAttrs, MetricsSettingsProvider
from typing_extensions import override

from faststream_sqs_sns.message import SqsBatchRawMessage, SqsRawMessage
from faststream_sqs_sns.response import SqsPublishCommand

if TYPE_CHECKING:
    from faststream.message.message import StreamMessage

__all__ = ("SqsMetricsSettingsProvider",)


class SqsMetricsSettingsProvider(
    MetricsSettingsProvider[SqsRawMessage | SqsBatchRawMessage, SqsPublishCommand],
):
    """Metric labels for SQS: a delivery is labelled by its queue, a publish by its target."""

    __slots__ = ("messaging_system",)

    def __init__(self) -> None:
        self.messaging_system = "aws_sqs"

    @override
    def get_consume_attrs_from_message(
        self,
        msg: "StreamMessage[Any]",
    ) -> ConsumeAttrs:
        raw: SqsRawMessage | SqsBatchRawMessage = msg.raw_message
        return {
            "destination_name": raw.queue,
            "message_size": len(msg.body),
            "messages_count": (
                len(raw.messages) if isinstance(raw, SqsBatchRawMessage) else 1
            ),
        }

    @override
    def get_publish_destination_name_from_cmd(
        self,
        cmd: SqsPublishCommand,
    ) -> str:
        return cmd.destination
