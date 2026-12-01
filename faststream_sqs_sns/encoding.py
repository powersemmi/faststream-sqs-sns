"""Message bodies and attributes on the wire, shared by the producer and the test broker.

SQS carries a body as text of a restricted character set. A body FastStream encoded to bytes
goes as text when it is UTF-8 of that set; otherwise it goes base64-encoded and marked with an
attribute of this package, which the parser reads back.
"""

import base64
import binascii
import re
from collections.abc import Mapping
from typing import Any

from faststream_sqs_sns._transport import Attribute

__all__ = (
    "BASE64",
    "CONTENT_TYPE",
    "CORRELATION_ID",
    "EMPTY",
    "ENCODING",
    "REPLY_TO",
    "build_attributes",
    "decode_body",
    "encode_body",
    "headers_from_attributes",
)

# FastStream's metadata travel as message attributes of these names.
CORRELATION_ID = "correlation_id"
CONTENT_TYPE = "content-type"
REPLY_TO = "reply_to"
# The marker of a body that is not the payload's text: base64, or the stand-in of an empty
# payload (SQS refuses an empty body).
ENCODING = "faststream-encoding"
BASE64 = "base64"
EMPTY = "empty"
EMPTY_BODY = "-"

# Any character outside what SQS accepts in a body:
# #x9 | #xA | #xD | #x20-#xD7FF | #xE000-#xFFFD | #x10000-#x10FFFF.
# Surrogates never come out of a strict UTF-8 decode, so the class needs no case for them.
_NOT_ALLOWED = re.compile(r"[^\t\n\r\x20-\ud7ff\ue000-\ufffd\U00010000-\U0010ffff]")


def encode_body(data: bytes) -> tuple[str, str | None]:
    """The body as SQS text, and the marker the body needs (``None`` for plain text).

    One UTF-8 decode (the clients take ``str`` anyway) and one regex search, both in C.
    """
    if not data:
        return EMPTY_BODY, EMPTY
    try:
        text = data.decode()
    except UnicodeDecodeError:
        return base64.b64encode(data).decode("ascii"), BASE64
    if _NOT_ALLOWED.search(text) is None:
        return text, None
    return base64.b64encode(data).decode("ascii"), BASE64


def decode_body(body: str, attributes: Mapping[str, Attribute]) -> bytes:
    """The bytes a body was published as."""
    marker = attributes.get(ENCODING)
    if marker is not None and marker[0] == EMPTY:
        return b""
    if marker is not None and marker[0] == BASE64:
        try:
            return base64.b64decode(body, validate=True)
        except binascii.Error:
            # Not ours after all: a foreign producer used the attribute name.
            return body.encode()
    return body.encode()


def _attribute(name: str, value: Any) -> Attribute:
    # `bool` is an `int`, and "True" is not a number SQS accepts: it is refused explicitly.
    if isinstance(value, str):
        return value, "String"
    if isinstance(value, bytes):
        return value, "Binary"
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value), "Number"
    msg = (
        f"Header {name!r} is a {type(value).__name__}; message attributes take str, "
        "bytes, int and float"
    )
    raise TypeError(msg)


def build_attributes(
    headers: Mapping[str, Any] | None,
    *,
    correlation_id: str | None,
    content_type: str | None,
    reply_to: str,
    encoding: str | None,
) -> dict[str, Attribute]:
    """Message attributes: the user headers plus FastStream's metadata.

    Each metadata attribute is omitted when empty.
    """
    attributes = {k: _attribute(k, v) for k, v in (headers or {}).items()}
    if correlation_id:
        attributes[CORRELATION_ID] = (correlation_id, "String")
    if content_type:
        attributes[CONTENT_TYPE] = (content_type, "String")
    if reply_to:
        attributes[REPLY_TO] = (reply_to, "String")
    if encoding:
        attributes[ENCODING] = (encoding, "String")
    return attributes


def headers_from_attributes(attributes: Mapping[str, Attribute]) -> dict[str, Any]:
    """Headers of a received message.

    ``String`` and ``Number`` become ``str``, ``Binary`` becomes ``bytes``; the base64 marker
    is not a header.
    """
    headers = {name: value for name, (value, _) in attributes.items()}
    headers.pop(ENCODING, None)
    return headers
