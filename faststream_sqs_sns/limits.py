"""The checks SQS and SNS apply to a send or a publish request.

The real producer leaves them to the service; the in-process test broker applies them, so a
request the service would reject is rejected in tests too, with the same exception type and
the service's error code.
"""

import re
from collections.abc import Sequence

from faststream_sqs_sns._transport import OutgoingBatchEntry, OutgoingMessage
from faststream_sqs_sns.exceptions import SqsServiceError

__all__ = (
    "MAX_ATTRIBUTES",
    "MAX_ATTRIBUTE_NAME",
    "MAX_BATCH_ENTRIES",
    "MAX_DELAY_SECONDS",
    "MAX_ID_LENGTH",
    "MAX_QUEUE_NAME",
    "MAX_SNS_MESSAGE_BYTES",
    "MAX_SQS_MESSAGE_BYTES",
    "MAX_TOPIC_NAME",
    "MAX_VISIBILITY_TIMEOUT",
    "MAX_WAIT_TIME",
    "message_size",
    "validate_attribute_name",
    "validate_batch",
    "validate_message",
    "validate_queue_name",
    "validate_topic_name",
)

# https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html
MAX_SQS_MESSAGE_BYTES = 1_048_576
# https://docs.aws.amazon.com/sns/latest/dg/sns-limits.html
MAX_SNS_MESSAGE_BYTES = 262_144
# https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-message-metadata.html
MAX_ATTRIBUTES = 10
# https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessageBatch.html
MAX_BATCH_ENTRIES = 10
# https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessage.html
MAX_DELAY_SECONDS = 900
# https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ChangeMessageVisibility.html
MAX_VISIBILITY_TIMEOUT = 43_200
# https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ReceiveMessage.html
MAX_WAIT_TIME = 20
# https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessage.html
MAX_ID_LENGTH = 128
# https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_CreateQueue.html
MAX_QUEUE_NAME = 80
# https://docs.aws.amazon.com/sns/latest/api/API_CreateTopic.html
MAX_TOPIC_NAME = 256
# https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-message-metadata.html
MAX_ATTRIBUTE_NAME = 256

_FIFO_SUFFIX = ".fifo"
_MAX_BATCH_ENTRY_ID = 80
_ATTRIBUTE_NAME = re.compile(r"[A-Za-z0-9_.\-]+")
_RESERVED_ATTRIBUTE_PREFIXES = ("aws.", "amazon.")
# Group and deduplication ids take the printable ASCII range without the space.
_MESSAGE_ID = re.compile(r"[\x21-\x7e]+")
_BATCH_ENTRY_ID = re.compile(r"[A-Za-z0-9_\-]+")
_NAME = re.compile(r"[A-Za-z0-9_\-]+")
_NUMBER = re.compile(r"[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?")
# The characters a message body may hold: #x9, #xA, #xD, #x20-#xD7FF, #xE000-#xFFFD and the
# astral planes. Anything else, a lone surrogate included, is a rejected body.
_FORBIDDEN_BODY_CHAR = re.compile(
    r"[^\x09\x0a\x0d\x20-\ud7ff\ue000-\ufffd\U00010000-\U0010ffff]"
)


def _error(topic: bool, message: str, *, sqs: str, sns: str) -> SqsServiceError:
    return SqsServiceError(message, code=sns if topic else sqs)


def message_size(message: OutgoingMessage) -> int:
    """The size AWS counts: the UTF-8 body plus each attribute's name, data type and value."""
    size = len(message.body.encode("utf-8", "surrogatepass"))
    for name, (value, data_type) in message.attributes.items():
        value_bytes = value if isinstance(value, bytes) else value.encode("utf-8")
        size += len(name.encode()) + len(data_type.encode()) + len(value_bytes)
    return size


def validate_attribute_name(name: str, *, topic: bool = False) -> None:
    """Reject a message attribute name the service does not accept."""
    problem = None
    if not 1 <= len(name) <= MAX_ATTRIBUTE_NAME:
        problem = f"is 1 to {MAX_ATTRIBUTE_NAME} characters"
    elif not _ATTRIBUTE_NAME.fullmatch(name):
        problem = "takes only letters, digits, underscores, hyphens and periods"
    elif name.startswith(".") or name.endswith(".") or ".." in name:
        problem = "has no leading or trailing period and no two periods in a row"
    elif name.lower().startswith(_RESERVED_ATTRIBUTE_PREFIXES):
        problem = "does not start with 'AWS.' or 'Amazon.' in any case"
    if problem is not None:
        msg = f"Invalid attribute name {name!r}: a name {problem}"
        raise _error(topic, msg, sqs="InvalidAttributeName", sns="InvalidParameterValue")


def _validate_attribute_value(
    name: str, value: str | bytes, data_type: str, *, topic: bool
) -> None:
    problem = None
    if not value:
        problem = "is empty"
    elif data_type == "Number" and (
        not isinstance(value, str) or not _NUMBER.fullmatch(value)
    ):
        problem = "is not a number"
    if problem is not None:
        msg = f"Invalid value of attribute {name!r}: it {problem}"
        raise _error(topic, msg, sqs="InvalidParameterValue", sns="InvalidParameterValue")


def _validate_message_id(kind: str, value: str, *, topic: bool) -> None:
    if not 1 <= len(value) <= MAX_ID_LENGTH or not _MESSAGE_ID.fullmatch(value):
        msg = (
            f"Invalid {kind} {value!r}: 1 to {MAX_ID_LENGTH} alphanumeric characters and "
            "punctuation"
        )
        raise _error(topic, msg, sqs="InvalidParameterValue", sns="InvalidParameter")


def validate_message(
    message: OutgoingMessage,
    *,
    topic: bool,
    fifo: bool,
    content_based_deduplication: bool,
) -> None:
    """Reject one message the service would refuse.

    Args:
        message: the message.
        topic: whether it is published to an SNS topic rather than sent to a queue.
        fifo: whether the destination is FIFO.
        content_based_deduplication: whether the destination derives the deduplication id.
    """
    if not message.body:
        msg = "A message body is at least one character"
        raise _error(topic, msg, sqs="MissingParameter", sns="InvalidParameter")
    if _FORBIDDEN_BODY_CHAR.search(message.body):
        msg = "The message body holds characters outside the allowed set"
        raise _error(topic, msg, sqs="InvalidMessageContents", sns="InvalidParameter")
    limit = MAX_SNS_MESSAGE_BYTES if topic else MAX_SQS_MESSAGE_BYTES
    size = message_size(message)
    if size > limit:
        msg = f"A message is at most {limit} bytes with its attributes, got {size}"
        raise _error(topic, msg, sqs="InvalidParameterValue", sns="InvalidParameter")
    if len(message.attributes) > MAX_ATTRIBUTES:
        msg = f"A message has at most {MAX_ATTRIBUTES} attributes, got {len(message.attributes)}"
        raise _error(topic, msg, sqs="InvalidParameterValue", sns="InvalidParameter")
    for name, (value, data_type) in message.attributes.items():
        validate_attribute_name(name, topic=topic)
        _validate_attribute_value(name, value, data_type, topic=topic)
    _validate_delay(message.delay, topic=topic, fifo=fifo)
    _validate_ordering(message, topic=topic, fifo=fifo, cbd=content_based_deduplication)


def _validate_delay(delay: int, *, topic: bool, fifo: bool) -> None:
    if delay and (topic or fifo):
        msg = "A per-message delay is only for standard queues"
        raise _error(topic, msg, sqs="InvalidParameterValue", sns="InvalidParameter")
    if not 0 <= delay <= MAX_DELAY_SECONDS:
        msg = f"A delay is 0 to {MAX_DELAY_SECONDS} seconds, got {delay}"
        raise _error(topic, msg, sqs="InvalidParameterValue", sns="InvalidParameter")


def _validate_ordering(
    message: OutgoingMessage, *, topic: bool, fifo: bool, cbd: bool
) -> None:
    group_id = message.group_id
    dedup_id = message.deduplication_id
    # A standard queue takes a group id as a tenant tag (fair queues); only FIFO takes a
    # deduplication id.
    if fifo and group_id is None:
        msg = "A message to a FIFO destination needs a group id"
        raise _error(topic, msg, sqs="MissingParameter", sns="InvalidParameter")
    if group_id is not None:
        _validate_message_id("group id", group_id, topic=topic)
    if dedup_id is not None:
        if not fifo:
            msg = "A deduplication id is only for FIFO destinations"
            raise _error(topic, msg, sqs="InvalidParameterValue", sns="InvalidParameter")
        _validate_message_id("deduplication id", dedup_id, topic=topic)
    elif fifo and not cbd:
        msg = (
            "A message to a FIFO destination needs a deduplication id unless the destination "
            "has content-based deduplication"
        )
        raise _error(topic, msg, sqs="InvalidParameterValue", sns="InvalidParameter")


def validate_batch(
    entries: Sequence[OutgoingBatchEntry],
    *,
    topic: bool,
    fifo: bool,
    content_based_deduplication: bool,
) -> None:
    """Reject a batch of sends or publishes the service would refuse.

    Args:
        entries: the batch.
        topic: whether it is published to an SNS topic rather than sent to a queue.
        fifo: whether the destination is FIFO.
        content_based_deduplication: whether the destination derives the deduplication id.
    """
    if not entries:
        msg = "A batch has at least one entry"
        raise SqsServiceError(msg, code="EmptyBatchRequest")
    if len(entries) > MAX_BATCH_ENTRIES:
        msg = f"A batch has at most {MAX_BATCH_ENTRIES} entries, got {len(entries)}"
        raise SqsServiceError(msg, code="TooManyEntriesInBatchRequest")
    ids = [entry.id for entry in entries]
    if len(set(ids)) != len(ids):
        msg = "The entry ids of a batch are distinct"
        raise SqsServiceError(msg, code="BatchEntryIdsNotDistinct")
    for entry_id in ids:
        if not 1 <= len(entry_id) <= _MAX_BATCH_ENTRY_ID or not _BATCH_ENTRY_ID.fullmatch(
            entry_id
        ):
            msg = (
                f"Invalid entry id {entry_id!r}: 1 to {_MAX_BATCH_ENTRY_ID} letters, digits, "
                "hyphens and underscores"
            )
            raise SqsServiceError(msg, code="InvalidBatchEntryId")
    limit = MAX_SNS_MESSAGE_BYTES if topic else MAX_SQS_MESSAGE_BYTES
    total = sum(message_size(entry.message) for entry in entries)
    if total > limit:
        msg = f"A batch is at most {limit} bytes in total, got {total}"
        raise SqsServiceError(msg, code="BatchRequestTooLong")
    for entry in entries:
        validate_message(
            entry.message,
            topic=topic,
            fifo=fifo,
            content_based_deduplication=content_based_deduplication,
        )


def _validate_name(
    kind: str, name: str, *, fifo: bool, max_length: int, topic: bool
) -> None:
    has_suffix = name.endswith(_FIFO_SUFFIX)
    bare = name.removesuffix(_FIFO_SUFFIX)
    problem = None
    if has_suffix != fifo:
        problem = "ends in '.fifo' if and only if it is FIFO"
    elif not bare or len(name) > max_length:
        problem = f"is 1 to {max_length} characters with the suffix"
    elif not _NAME.fullmatch(bare):
        problem = "takes only letters, digits, hyphens and underscores"
    if problem is not None:
        msg = f"Invalid {kind} name {name!r}: a name {problem}"
        raise _error(topic, msg, sqs="InvalidParameterValue", sns="InvalidParameter")


def validate_queue_name(name: str, *, fifo: bool) -> None:
    """Reject a queue name the service does not accept; the suffix counts in the length."""
    _validate_name("queue", name, fifo=fifo, max_length=MAX_QUEUE_NAME, topic=False)


def validate_topic_name(name: str, *, fifo: bool) -> None:
    """Reject a topic name the service does not accept; the suffix counts in the length."""
    _validate_name("topic", name, fifo=fifo, max_length=MAX_TOPIC_NAME, topic=True)
