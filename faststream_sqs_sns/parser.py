from typing import TYPE_CHECKING, Any

from faststream.message import decode_message

from faststream_sqs_sns.encoding import (
    CONTENT_TYPE,
    CORRELATION_ID,
    REPLY_TO,
    decode_body,
    headers_from_attributes,
)

from .message import SqsBatchMessage, SqsMessage

if TYPE_CHECKING:
    from faststream._internal.basic_types import DecodedMessage
    from faststream.message import StreamMessage

    from .message import SqsBatchRawMessage, SqsRawMessage

__all__ = ("SqsBatchParser", "SqsParser")


class SqsParser:
    """Turns a received message into a FastStream message: attributes are its headers."""

    __slots__ = ()

    async def parse_message(self, message: "SqsRawMessage") -> SqsMessage:  # ruff: ignore[no-self-use]
        received = message.received
        headers = headers_from_attributes(received.attributes)
        return SqsMessage(
            raw_message=message,
            body=decode_body(received.body, received.attributes),
            headers=headers,
            reply_to=headers.get(REPLY_TO, ""),
            content_type=headers.get(CONTENT_TYPE),
            # upstream parsers fall back to the message id
            correlation_id=headers.get(CORRELATION_ID) or received.message_id,
            message_id=received.message_id,
        )

    async def decode_message(  # ruff: ignore[no-self-use]
        self, msg: "StreamMessage[SqsRawMessage]"
    ) -> "DecodedMessage":
        return decode_message(msg)


class SqsBatchParser:
    """Turns the messages of one receive into one FastStream message with a list body."""

    __slots__ = ()

    async def parse_batch(  # ruff: ignore[no-self-use]
        self, message: "SqsBatchRawMessage"
    ) -> SqsBatchMessage:
        body: list[Any] = []
        batch_headers: list[dict[str, Any]] = []
        for m in message.messages:
            received = m.received
            body.append(decode_body(received.body, received.attributes))
            batch_headers.append(headers_from_attributes(received.attributes))

        headers = batch_headers[0] if batch_headers else {}
        first = message.messages[0].message_id if message.messages else ""
        return SqsBatchMessage(
            raw_message=message,
            body=body,
            headers=headers,
            batch_headers=batch_headers,
            reply_to=headers.get(REPLY_TO, ""),
            content_type=headers.get(CONTENT_TYPE),
            correlation_id=headers.get(CORRELATION_ID) or first,
            message_id=first,
        )

    async def decode_batch(  # ruff: ignore[no-self-use]
        self, msg: "StreamMessage[SqsBatchRawMessage]"
    ) -> "DecodedMessage":
        parser = SqsParser()
        return [
            decode_message(await parser.parse_message(m))
            for m in msg.raw_message.messages
        ]
