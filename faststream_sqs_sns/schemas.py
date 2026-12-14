"""The resources a subscriber or publisher is bound to: queues, topics, redrive policies."""

import json
import re
from collections.abc import Mapping
from dataclasses import KW_ONLY, dataclass, field, replace
from typing import Any
from urllib.parse import urlsplit

from faststream._internal._compat import json_dumps, json_loads
from faststream.exceptions import SetupError

from faststream_sqs_sns import limits
from faststream_sqs_sns._filter import FilterPolicyScope

__all__ = (
    "FilterPolicy",
    "FilterPolicyScope",
    "RedrivePolicy",
    "SnsTopic",
    "SqsQueue",
    "is_queue_arn",
    "is_topic_arn",
    "partition_for_region",
    "queue_arn_parts",
    "topic_arn",
    "topic_arn_parts",
)

_FIFO_SUFFIX = ".fifo"
_MAX_RECEIVE_COUNT = 1000
_ACCOUNT_ID = re.compile(r"\d{12}")
_ARN_TAIL = r":([^:\s]+):([^:\s]+):([^:\s]+)"
_QUEUE_ARN = re.compile(r"arn:([^:\s]+):sqs" + _ARN_TAIL)
_TOPIC_ARN = re.compile(r"arn:([^:\s]+):sns" + _ARN_TAIL)
_QUEUE_ARN_PREFIX = re.compile(r"arn:[^:]+:sqs:")
_TOPIC_ARN_PREFIX = re.compile(r"arn:[^:]+:sns:")


def is_topic_arn(value: str) -> bool:
    """Whether the value starts like an SNS topic ARN (``arn:<partition>:sns:``)."""
    return _TOPIC_ARN_PREFIX.match(value) is not None


def is_queue_arn(value: str) -> bool:
    """Whether the value starts like an SQS queue ARN (``arn:<partition>:sqs:``)."""
    return _QUEUE_ARN_PREFIX.match(value) is not None


def partition_for_region(region: str) -> str:
    """The AWS partition a region belongs to."""
    if region.startswith("cn-"):
        return "aws-cn"
    if region.startswith("us-gov-"):
        return "aws-us-gov"
    return "aws"


def topic_arn(region: str, account_id: str, name: str) -> str:
    """The ARN of a topic, with the partition taken from the region."""
    return f"arn:{partition_for_region(region)}:sns:{region}:{account_id}:{name}"


def queue_arn_parts(arn: str) -> tuple[str, str, str, str]:
    """Split a queue ARN into ``(partition, region, account, name)``.

    Raises:
        SetupError: the value is not a queue ARN.
    """
    match = _QUEUE_ARN.fullmatch(arn)
    if match is None:
        msg = f"Not an SQS queue ARN (arn:<partition>:sqs:<region>:<account>:<name>): {arn!r}"
        raise SetupError(msg)
    partition, region, account, name = match.groups()
    return partition, region, account, name


def topic_arn_parts(arn: str) -> tuple[str, str, str, str]:
    """Split a topic ARN into ``(partition, region, account, name)``.

    Raises:
        SetupError: the value is not a topic ARN.
    """
    match = _TOPIC_ARN.fullmatch(arn)
    if match is None:
        msg = f"Not an SNS topic ARN (arn:<partition>:sns:<region>:<account>:<name>): {arn!r}"
        raise SetupError(msg)
    partition, region, account, name = match.groups()
    return partition, region, account, name


def _resolve_fifo(kind: str, name: str, bare: str, fifo: bool | None) -> bool:
    has_suffix = bare.endswith(_FIFO_SUFFIX)
    if fifo is None:
        return has_suffix
    if fifo and not has_suffix:
        msg = (
            f"{kind} {name!r} is declared fifo=True, but its name does not end in '.fifo'"
        )
        raise SetupError(msg)
    if not fifo and has_suffix:
        msg = f"{kind} {name!r} is declared fifo=False, but its name ends in '.fifo'"
        raise SetupError(msg)
    return fifo


def _check_range(what: str, value: int, low: int, high: int) -> None:
    if not low <= value <= high:
        msg = f"{what} must be between {low} and {high}, got {value}"
        raise SetupError(msg)


@dataclass(frozen=True, slots=True)
class RedrivePolicy:
    """Where a queue sends a message that was received too many times.

    Attributes:
        dead_letter_queue: the dead-letter queue, a name, URL, ARN or a queue schema.
        max_receive_count: receives after which the message moves, 1 to 1000.
    """

    dead_letter_queue: "str | SqsQueue"
    max_receive_count: int

    def __post_init__(self) -> None:
        _check_range("max_receive_count", self.max_receive_count, 1, _MAX_RECEIVE_COUNT)

    @property
    def dead_letter_queue_schema(self) -> "SqsQueue":
        """The dead-letter queue as a schema."""
        if isinstance(self.dead_letter_queue, str):
            return SqsQueue(self.dead_letter_queue)
        return self.dead_letter_queue


@dataclass(frozen=True, slots=True)
class SqsQueue:
    """An SQS queue.

    Attributes:
        name: a queue name, a queue URL (``http://`` or ``https://``) or a queue ARN.
        declare: create the queue at start when it does not exist.
        fifo: whether the queue is FIFO; ``None`` infers it from the ``.fifo`` suffix. After
            construction it holds the resolved value.
        visibility_timeout: seconds, 0 to 43200; ``None`` uses the queue's own value.
        wait_time: long-poll seconds of one receive, 0 to 20.
        max_messages: messages of one receive, 1 to 10.
        redrive: the dead-letter policy applied on declaration.
        attributes: queue attributes in the service's spelling, applied on declaration; the
            typed fields win over the same key.

    Raises:
        SetupError: a value is out of range, ``fifo`` disagrees with the name or an ARN is
            malformed.
    """

    name: str
    _: KW_ONLY
    declare: bool = False
    fifo: bool | None = None
    visibility_timeout: int | None = None
    wait_time: int = limits.MAX_WAIT_TIME
    max_messages: int = limits.MAX_BATCH_ENTRIES
    redrive: RedrivePolicy | None = None
    # A dict is unhashable; the schema stays hashable without it.
    attributes: Mapping[str, str] = field(default_factory=dict, hash=False)

    def __post_init__(self) -> None:
        if not self.name:
            msg = "A queue name is empty"
            raise SetupError(msg)
        if is_queue_arn(self.name):
            queue_arn_parts(self.name)
        _check_range("wait_time", self.wait_time, 0, limits.MAX_WAIT_TIME)
        _check_range("max_messages", self.max_messages, 1, limits.MAX_BATCH_ENTRIES)
        if self.visibility_timeout is not None:
            _check_range(
                "visibility_timeout",
                self.visibility_timeout,
                0,
                limits.MAX_VISIBILITY_TIMEOUT,
            )
        object.__setattr__(
            self, "fifo", _resolve_fifo("Queue", self.name, self.queue_name, self.fifo)
        )

    @property
    def is_url(self) -> bool:
        """Whether the name is a queue URL."""
        return self.name.startswith(("http://", "https://"))

    @property
    def is_arn(self) -> bool:
        """Whether the name is a queue ARN."""
        return is_queue_arn(self.name)

    @property
    def queue_name(self) -> str:
        """The bare queue name: the last path segment of a URL, the name part of an ARN."""
        if self.is_url:
            segments = self._path_segments()
            return segments[-1] if segments else ""
        if self.is_arn:
            return self.name.rsplit(":", 1)[-1]
        return self.name

    @property
    def account_id(self) -> str | None:
        """The owner account an ARN or a URL path (``/<account>/<name>``) names."""
        if self.is_arn:
            return queue_arn_parts(self.name)[2]
        if self.is_url:
            segments = self._path_segments()
            if len(segments) == 2 and _ACCOUNT_ID.fullmatch(segments[0]):
                return segments[0]
        return None

    def _path_segments(self) -> list[str]:
        return [part for part in urlsplit(self.name).path.split("/") if part]

    def with_prefix(self, prefix: str) -> "SqsQueue":
        """The queue with a router prefix; a URL or an ARN is returned as is."""
        if not prefix or self.is_url or self.is_arn:
            return self
        return replace(self, name=prefix + self.name)

    def declare_attributes(self, dead_letter_arn: str | None = None) -> dict[str, str]:
        """The attributes ``CreateQueue`` takes: the user's, then the typed fields.

        Raises:
            ValueError: ``redrive`` is set and ``dead_letter_arn`` is missing.
        """
        attributes = dict(self.attributes)
        if self.fifo:
            attributes["FifoQueue"] = "true"
        if self.visibility_timeout is not None:
            attributes["VisibilityTimeout"] = str(self.visibility_timeout)
        attributes["ReceiveMessageWaitTimeSeconds"] = str(self.wait_time)
        if self.redrive is not None:
            if dead_letter_arn is None:
                msg = "dead_letter_arn is required when the queue has a redrive policy"
                raise ValueError(msg)
            attributes["RedrivePolicy"] = json_dumps({
                "deadLetterTargetArn": dead_letter_arn,
                "maxReceiveCount": self.redrive.max_receive_count,
            }).decode()
        return attributes

    @property
    def content_based_deduplication(self) -> bool:
        """Whether the declaration enables content-based deduplication."""
        return self.attributes.get("ContentBasedDeduplication") == "true"


@dataclass(frozen=True, slots=True)
class SnsTopic:
    """An SNS topic.

    Attributes:
        name: a topic name or a topic ARN.
        declare: create the topic at start when it does not exist.
        fifo: whether the topic is FIFO; ``None`` infers it from the ``.fifo`` suffix. After
            construction it holds the resolved value.
        attributes: topic attributes in the service's spelling, applied on declaration.

    Raises:
        SetupError: ``fifo`` disagrees with the name or an ARN is malformed.
    """

    name: str
    _: KW_ONLY
    declare: bool = False
    fifo: bool | None = None
    attributes: Mapping[str, str] = field(default_factory=dict, hash=False)

    def __post_init__(self) -> None:
        if not self.name:
            msg = "A topic name is empty"
            raise SetupError(msg)
        if self.is_arn:
            topic_arn_parts(self.name)
        object.__setattr__(
            self, "fifo", _resolve_fifo("Topic", self.name, self.topic_name, self.fifo)
        )

    @property
    def is_arn(self) -> bool:
        """Whether the name is a topic ARN."""
        return is_topic_arn(self.name)

    @property
    def topic_name(self) -> str:
        """The bare topic name: the name part of an ARN."""
        if self.is_arn:
            return self.name.rsplit(":", 1)[-1]
        return self.name

    def with_prefix(self, prefix: str) -> "SnsTopic":
        """The topic with a router prefix; an ARN is returned as is."""
        if not prefix or self.is_arn:
            return self
        return replace(self, name=prefix + self.name)

    def declare_attributes(self) -> dict[str, str]:
        """The attributes ``CreateTopic`` takes: the user's, then ``FifoTopic``."""
        attributes = dict(self.attributes)
        if self.fifo:
            attributes["FifoTopic"] = "true"
        return attributes

    @property
    def content_based_deduplication(self) -> bool:
        """Whether the declaration enables content-based deduplication."""
        return self.attributes.get("ContentBasedDeduplication") == "true"


@dataclass(frozen=True, slots=True)
class FilterPolicy:
    """An SNS subscription filter policy: which messages of the topic reach the queue.

    The policy is checked against the SNS constraints when it is built, and taken as JSON
    at that moment: a later change of the mapping passed in changes nothing.

    Attributes:
        policy: the policy document in the SNS syntax, such as
            ``{"kind": ["order"], "total": [{"numeric": [">", 100]}]}``.
        scope: ``"MessageAttributes"`` (the SNS default) matches the message attributes,
            that is the headers; ``"MessageBody"`` matches the keys of a JSON object body
            and takes nested keys.

    Raises:
        SetupError: the policy breaks an SNS constraint.

    Examples:
        >>> @broker.subscriber(
        ...     SqsQueue("large-orders", declare=True),
        ...     topic=SnsTopic("events", declare=True),
        ...     filter_policy=FilterPolicy(
        ...         {"order": {"total": [{"numeric": [">", 1000]}]}}, scope="MessageBody"
        ...     ),
        ... )
        ... async def large_orders(event: dict[str, dict[str, int]]) -> None: ...
    """

    policy: Mapping[str, Any] = field(hash=False)
    _: KW_ONLY
    scope: FilterPolicyScope = "MessageAttributes"
    document: str = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        limits.validate_filter_policy(self.policy, self.scope)
        # Compact and the same whether or not orjson is installed: the document is what
        # the subscription is compared with and what the AsyncAPI description shows.
        document = json.dumps(  # ruff: ignore[banned-api]
            self.policy, separators=(",", ":"), ensure_ascii=False
        )
        object.__setattr__(self, "document", document)
        # a copy of its own: what was validated is what is sent and matched
        object.__setattr__(self, "policy", json_loads(document))
