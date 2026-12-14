"""The checks SQS and SNS apply to a send or a publish request.

The real producer leaves them to the service; the in-process test broker applies them, so a
request the service would reject is rejected in tests too, with the same exception type and
the service's error code.
"""

import json
import math
import re
from collections.abc import Mapping, Sequence
from decimal import Decimal
from ipaddress import ip_network
from typing import Any, Final

from faststream.exceptions import SetupError

from faststream_sqs_sns._filter import count_wildcards, or_branches
from faststream_sqs_sns._transport import OutgoingBatchEntry, OutgoingMessage
from faststream_sqs_sns.exceptions import SqsServiceError

__all__ = (
    "MAX_ATTRIBUTES",
    "MAX_ATTRIBUTE_NAME",
    "MAX_BATCH_ENTRIES",
    "MAX_DELAY_SECONDS",
    "MAX_FILTER_NUMERIC",
    "MAX_FILTER_NUMERIC_DECIMALS",
    "MAX_FILTER_POLICY_BYTES",
    "MAX_FILTER_POLICY_COMBINATIONS",
    "MAX_FILTER_POLICY_KEYS",
    "MAX_FILTER_WILDCARDS",
    "MAX_FILTER_WILDCARD_COMPLEXITY",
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
    "validate_filter_policy",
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

# https://docs.aws.amazon.com/sns/latest/dg/subscription-filter-policy-constraints.html
MAX_FILTER_POLICY_KEYS = 5
MAX_FILTER_POLICY_COMBINATIONS = 150
MAX_FILTER_POLICY_BYTES = 262_144
# The numeric bounds are the documented ones. SNS may accept a wider range or more decimals,
# but a policy kept within the documented limits behaves the same on every SNS deployment and
# in the test broker, so a wider value is refused at setup rather than left to chance.
MAX_FILTER_NUMERIC = 1_000_000_000
MAX_FILTER_NUMERIC_DECIMALS = 5
MAX_FILTER_WILDCARDS = 3
MAX_FILTER_WILDCARD_COMPLEXITY = 100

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


_FILTER_SCOPES: Final = ("MessageAttributes", "MessageBody")
_STRING_OPERATORS: Final = ("prefix", "suffix", "equals-ignore-case")
_NUMERIC_OPERATORS: Final = ("=", "<", "<=", ">", ">=")


def _is_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _filter_error(path: str, problem: str) -> SetupError:
    return SetupError(f"Invalid filter policy at {path}: {problem}")


def validate_filter_policy(policy: Mapping[str, Any], scope: str) -> None:
    """Reject a subscription filter policy SNS would refuse; run once at setup.

    Args:
        policy: the policy, as it is sent to SNS.
        scope: `MessageAttributes` or `MessageBody`.

    Raises:
        SetupError: the policy breaks a constraint; the message names the field.
    """
    if scope not in _FILTER_SCOPES:
        msg = f"Invalid filter policy scope {scope!r}: one of {', '.join(_FILTER_SCOPES)}"
        raise SetupError(msg)
    if not isinstance(policy, Mapping):
        msg = f"A filter policy is a JSON object, got {type(policy).__name__}"
        raise SetupError(msg)
    if not policy:
        msg = "A filter policy is not empty: pass filter_policy=None to receive every message"
        raise SetupError(msg)
    try:
        # The compact UTF-8 form: the smallest text the policy can be sent as, independent of
        # whether the JSON library of the environment pads or escapes.
        size = len(
            json.dumps(policy, separators=(",", ":"), ensure_ascii=False).encode()  # ruff: ignore[banned-api]
        )
    except (TypeError, ValueError) as exc:
        msg = f"A filter policy is JSON-serializable: {exc}"
        raise SetupError(msg) from exc
    if size > MAX_FILTER_POLICY_BYTES:
        msg = f"A filter policy is at most {MAX_FILTER_POLICY_BYTES} bytes of JSON, got {size}"
        raise SetupError(msg)
    wildcard_points = [0]
    combinations, keys = _validate_filter_object(
        policy,
        "policy",
        depth=1,
        nested=scope == "MessageBody",
        wildcard_points=wildcard_points,
    )
    if keys > MAX_FILTER_POLICY_KEYS:
        msg = (
            f"A filter policy has at most {MAX_FILTER_POLICY_KEYS} keys (leaf keys when "
            f"nested), got {keys}"
        )
        raise SetupError(msg)
    if combinations > MAX_FILTER_POLICY_COMBINATIONS:
        msg = (
            f"A filter policy has at most {MAX_FILTER_POLICY_COMBINATIONS} value combinations "
            f"(the values of each key multiplied, times its nesting level), got {combinations}"
        )
        raise SetupError(msg)
    if wildcard_points[0] > MAX_FILTER_WILDCARD_COMPLEXITY:
        msg = (
            f"The wildcards of a filter policy cost at most {MAX_FILTER_WILDCARD_COMPLEXITY} "
            f"points, got {wildcard_points[0]}"
        )
        raise SetupError(msg)


def _validate_filter_object(
    obj: Mapping[str, Any],
    path: str,
    *,
    depth: int,
    nested: bool,
    wildcard_points: list[int],
) -> tuple[int, int]:
    """Check one object of a policy; return its value combinations and leaf key count."""
    if not obj:
        raise _filter_error(path, "an object has at least one key")
    branches = or_branches(obj)
    combinations = 1
    keys = 0
    for key, rules in obj.items():
        if branches is not None and key == "$or":
            continue
        where = f"{path}.{key}"
        if isinstance(rules, Mapping):
            if not nested:
                raise _filter_error(
                    where, "the MessageAttributes scope takes no nested policy"
                )
            inner_combinations, inner_keys = _validate_filter_object(
                rules,
                where,
                depth=depth + 1,
                nested=nested,
                wildcard_points=wildcard_points,
            )
            combinations *= inner_combinations
            keys += inner_keys
            continue
        _validate_filter_rules(key, rules, where, wildcard_points)
        combinations *= len(rules) * depth
        keys += 1
    if branches is not None:
        total = 0
        widest = 0
        for index, branch in enumerate(branches):
            branch_combinations, branch_keys = _validate_filter_object(
                branch,
                f"{path}.$or[{index}]",
                depth=depth,
                nested=nested,
                wildcard_points=wildcard_points,
            )
            total += branch_combinations
            widest = max(widest, branch_keys)
        combinations *= total
        keys += widest
    return combinations, keys


def _validate_filter_rules(
    key: str, rules: object, path: str, wildcard_points: list[int]
) -> None:
    if not isinstance(rules, list):
        hint = ""
        if key == "$or":
            hint = " (`$or` is an operator only for an array of at least two objects)"
        raise _filter_error(path, f"the value is an array of rules or an object{hint}")
    if not rules:
        raise _filter_error(path, "an array of rules is not empty")
    try:
        points = sum(_validate_filter_rule(rule, path) for rule in rules)
    except SetupError as exc:
        if key != "$or":
            raise
        msg = f"{exc} (`$or` is an operator only for an array of at least two objects)"
        raise SetupError(msg) from exc
    wildcard_points[0] += points * len(rules)


def _validate_filter_rule(rule: object, path: str) -> int:
    """Check one rule; return its wildcard points."""
    if rule is None or isinstance(rule, (str, bool)) or _is_number(rule):
        return 0
    if not isinstance(rule, dict):
        raise _filter_error(
            path, "a rule is a string, a number, true, false, null or an operator"
        )
    if len(rule) != 1:
        raise _filter_error(path, "an operator object has exactly one operator")
    operator, argument = next(iter(rule.items()))
    if operator in _STRING_OPERATORS:
        if not isinstance(argument, str):
            raise _filter_error(path, f"`{operator}` takes a string")
    elif operator == "wildcard":
        return _wildcard_points(argument, path)
    elif operator == "exists":
        if not isinstance(argument, bool):
            raise _filter_error(path, "`exists` takes true or false")
    elif operator == "anything-but":
        return _validate_anything_but(argument, path)
    elif operator == "numeric":
        _validate_numeric(argument, path)
    elif operator == "cidr":
        _validate_cidr(argument, path)
    else:
        raise _filter_error(path, f"unknown operator {operator!r}")
    return 0


def _wildcard_points(pattern: object, path: str) -> int:
    if not isinstance(pattern, str):
        raise _filter_error(path, "`wildcard` takes a string")
    stars = count_wildcards(pattern)
    if stars > MAX_FILTER_WILDCARDS:
        raise _filter_error(
            path, f"a wildcard has at most {MAX_FILTER_WILDCARDS} `*`, got {stars}"
        )
    return 1 if stars <= 1 else 3 * stars


def _validate_anything_but(argument: object, path: str) -> int:
    if isinstance(argument, dict):
        if len(argument) != 1:
            raise _filter_error(
                path, "`anything-but` takes one of prefix, suffix and wildcard"
            )
        operator, value = next(iter(argument.items()))
        if operator == "wildcard":
            return _wildcard_points(value, path)
        if operator not in {"prefix", "suffix"} or not isinstance(value, str):
            raise _filter_error(
                path,
                "`anything-but` takes a prefix, a suffix or a wildcard, each a string",
            )
        return 1
    items = argument if isinstance(argument, list) else [argument]
    if not items:
        raise _filter_error(path, "`anything-but` takes at least one value")
    for item in items:
        if not isinstance(item, str) and not _is_number(item):
            raise _filter_error(path, "`anything-but` takes strings or numbers")
    return 1


def _validate_numeric(terms: object, path: str) -> None:
    if not isinstance(terms, list) or len(terms) not in {2, 4}:
        raise _filter_error(
            path, "`numeric` takes [operator, number] or [>|>=, number, <|<=, number]"
        )
    for operator, operand in zip(terms[0::2], terms[1::2], strict=True):
        if operator not in _NUMERIC_OPERATORS:
            raise _filter_error(path, f"unknown numeric operator {operator!r}")
        _validate_numeric_operand(operand, path)
    if len(terms) == 4:
        if terms[0] not in {">", ">="} or terms[2] not in {"<", "<="}:
            raise _filter_error(
                path, "a numeric range is `>` or `>=` followed by `<` or `<=`"
            )
        if terms[1] >= terms[3]:
            raise _filter_error(path, "the bottom of a numeric range is below its top")


def _validate_numeric_operand(operand: Any, path: str) -> None:
    if not _is_number(operand) or not math.isfinite(operand):
        raise _filter_error(path, f"a numeric operand is a number, got {operand!r}")
    if abs(operand) > MAX_FILTER_NUMERIC:
        raise _filter_error(
            path,
            f"a numeric operand is within -{MAX_FILTER_NUMERIC} and {MAX_FILTER_NUMERIC}",
        )
    exponent = Decimal(repr(operand)).as_tuple().exponent
    if isinstance(exponent, int) and -exponent > MAX_FILTER_NUMERIC_DECIMALS:
        raise _filter_error(
            path,
            f"a numeric operand has at most {MAX_FILTER_NUMERIC_DECIMALS} decimal digits",
        )


def _validate_cidr(argument: object, path: str) -> None:
    if not isinstance(argument, str):
        raise _filter_error(path, "`cidr` takes a string")
    if "/" not in argument:
        raise _filter_error(
            path, "`cidr` takes an address with a prefix length, like 10.0.0.0/24"
        )
    try:
        ip_network(argument)
    except ValueError as exc:
        raise _filter_error(path, f"`cidr` takes an IPv4 or IPv6 block: {exc}") from exc
