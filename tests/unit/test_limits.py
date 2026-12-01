import string
from contextlib import AbstractContextManager

import pytest

from faststream_sqs_sns import limits
from faststream_sqs_sns._transport import OutgoingBatchEntry, OutgoingMessage
from faststream_sqs_sns.exceptions import SqsServiceError

GROUP_CHARS = string.punctuation


def msg(body: str = "x", **kwargs: object) -> OutgoingMessage:
    kwargs.setdefault("attributes", {})
    return OutgoingMessage(body, **kwargs)  # type: ignore[arg-type]


def entry(entry_id: str = "e1", body: str = "x", **kwargs: object) -> OutgoingBatchEntry:
    return OutgoingBatchEntry(entry_id, msg(body, **kwargs))


def check(
    message: OutgoingMessage,
    *,
    topic: bool = False,
    fifo: bool = False,
    cbd: bool = False,
) -> None:
    limits.validate_message(
        message, topic=topic, fifo=fifo, content_based_deduplication=cbd
    )


def check_batch(
    entries: list[OutgoingBatchEntry],
    *,
    topic: bool = False,
    fifo: bool = False,
    cbd: bool = False,
) -> None:
    limits.validate_batch(
        entries, topic=topic, fifo=fifo, content_based_deduplication=cbd
    )


def rejected(code: str) -> AbstractContextManager[pytest.ExceptionInfo[SqsServiceError]]:
    return pytest.raises(SqsServiceError, check=lambda e: e.code == code)


@pytest.mark.parametrize(
    ("name", "value"),
    (
        ("MAX_SQS_MESSAGE_BYTES", 1_048_576),
        ("MAX_SNS_MESSAGE_BYTES", 262_144),
        ("MAX_ATTRIBUTES", 10),
        ("MAX_BATCH_ENTRIES", 10),
        ("MAX_DELAY_SECONDS", 900),
        ("MAX_VISIBILITY_TIMEOUT", 43_200),
        ("MAX_WAIT_TIME", 20),
        ("MAX_ID_LENGTH", 128),
        ("MAX_QUEUE_NAME", 80),
        ("MAX_TOPIC_NAME", 256),
        ("MAX_ATTRIBUTE_NAME", 256),
    ),
)
def test_constants(name: str, value: int) -> None:
    assert getattr(limits, name) == value


def test_message_size_counts_body_and_attribute_parts() -> None:
    message = msg(
        "héllo",  # 6 bytes
        attributes={
            "ab": ("é", "String"),  # 2 + 6 + 2
            "bin": (b"\x00\x01\x02", "Binary"),  # 3 + 6 + 3
            "n": ("12", "Number"),  # 1 + 6 + 2
        },
    )

    assert limits.message_size(message) == 6 + 10 + 12 + 9


def test_message_size_of_plain_body() -> None:
    assert limits.message_size(msg("abc")) == 3


def test_sqs_size_boundary() -> None:
    check(msg("a" * limits.MAX_SQS_MESSAGE_BYTES))
    with rejected("InvalidParameterValue"):
        check(msg("a" * (limits.MAX_SQS_MESSAGE_BYTES + 1)))


def test_sns_size_boundary() -> None:
    check(msg("a" * limits.MAX_SNS_MESSAGE_BYTES), topic=True)
    with rejected("InvalidParameter"):
        check(msg("a" * (limits.MAX_SNS_MESSAGE_BYTES + 1)), topic=True)


def test_size_counts_attributes() -> None:
    body = "a" * (limits.MAX_SQS_MESSAGE_BYTES - 10)

    with rejected("InvalidParameterValue"):
        check(msg(body, attributes={"name": ("value", "String")}))


def test_empty_body() -> None:
    with rejected("MissingParameter"):
        check(msg(""))
    with rejected("InvalidParameter"):
        check(msg(""), topic=True)


@pytest.mark.parametrize("body", ("a\x00b", "a\x08b", "a￾b", "a\ud800b"))
def test_body_characters_outside_the_allowed_set(body: str) -> None:
    with rejected("InvalidMessageContents"):
        check(msg(body))
    with rejected("InvalidParameter"):
        check(msg(body), topic=True)


def test_body_allowed_whitespace_and_astral() -> None:
    check(msg("a\tb\nc\rd \U0001f600"))


@pytest.mark.parametrize(
    "name",
    ("a", "A.b-c_d", "x" * 256, "a.b"),
)
def test_attribute_name_valid(name: str) -> None:
    limits.validate_attribute_name(name)


@pytest.mark.parametrize(
    "name",
    (
        "",
        "x" * 257,
        ".a",
        "a.",
        "a..b",
        "a b",
        "a/b",
        "é",
        "AWS.x",
        "aws.x",
        "Amazon.x",
        "AMAZON.x",
    ),
)
def test_attribute_name_invalid(name: str) -> None:
    with rejected("InvalidAttributeName"):
        limits.validate_attribute_name(name)


def test_attribute_name_invalid_on_topic_code() -> None:
    with rejected("InvalidParameterValue"):
        limits.validate_attribute_name("a..b", topic=True)


def test_attribute_prefix_must_be_followed_by_dot() -> None:
    limits.validate_attribute_name("AWSx")
    limits.validate_attribute_name("Amazonx")


def test_attribute_count() -> None:
    ten = {f"a{i}": ("v", "String") for i in range(10)}
    check(msg(attributes=ten))
    with rejected("InvalidParameterValue"):
        check(msg(attributes={**ten, "a10": ("v", "String")}))
    with rejected("InvalidParameter"):
        check(msg(attributes={**ten, "a10": ("v", "String")}), topic=True)


def test_attribute_name_checked_in_message() -> None:
    with rejected("InvalidAttributeName"):
        check(msg(attributes={"AWS.x": ("v", "String")}))


@pytest.mark.parametrize("value", ("1", "-1", "+1.5", ".5", "1e10", "1E-3", "5."))
def test_number_values_valid(value: str) -> None:
    check(msg(attributes={"n": (value, "Number")}))


@pytest.mark.parametrize("value", ("", "abc", "1 ", "nan", "inf", "1_0", "--1", "0x10"))
def test_number_values_invalid(value: str) -> None:
    with rejected("InvalidParameterValue"):
        check(msg(attributes={"n": (value, "Number")}))


def test_empty_string_and_binary_values_are_rejected() -> None:
    with rejected("InvalidParameterValue"):
        check(msg(attributes={"s": ("", "String")}))
    with rejected("InvalidParameterValue"):
        check(msg(attributes={"b": (b"", "Binary")}))


def test_delay() -> None:
    check(msg(delay=0))
    check(msg(delay=900))
    check(msg(delay=30))
    with rejected("InvalidParameterValue"):
        check(msg(delay=901))
    with rejected("InvalidParameterValue"):
        check(msg(delay=-1))


def test_delay_on_fifo_or_topic_is_rejected() -> None:
    with rejected("InvalidParameterValue"):
        check(msg(delay=5, group_id="g", deduplication_id="d"), fifo=True)
    with rejected("InvalidParameter"):
        check(msg(delay=5), topic=True)
    with rejected("InvalidParameter"):
        check(msg(delay=5, group_id="g", deduplication_id="d"), topic=True, fifo=True)


def test_fifo_requires_group_id() -> None:
    with rejected("MissingParameter"):
        check(msg(deduplication_id="d"), fifo=True)
    with rejected("InvalidParameter"):
        check(msg(deduplication_id="d"), fifo=True, topic=True)
    check(msg(group_id="g", deduplication_id="d"), fifo=True)


def test_fifo_without_deduplication_id_needs_content_based_deduplication() -> None:
    with rejected("InvalidParameterValue"):
        check(msg(group_id="g"), fifo=True)
    with rejected("InvalidParameter"):
        check(msg(group_id="g"), fifo=True, topic=True)
    check(msg(group_id="g"), fifo=True, cbd=True)


def test_group_id_is_accepted_on_a_standard_queue() -> None:
    # Fair queues: a standard queue takes a group id as a tenant tag.
    check(msg(group_id="tenant"))


def test_deduplication_id_on_a_standard_destination_is_rejected() -> None:
    with rejected("InvalidParameterValue"):
        check(msg(deduplication_id="d"))
    with rejected("InvalidParameter"):
        check(msg(deduplication_id="d"), topic=True)


@pytest.mark.parametrize("value", ("a", "x" * 128, GROUP_CHARS, "Az09"))
def test_ids_valid(value: str) -> None:
    check(msg(group_id=value, deduplication_id=value), fifo=True)


@pytest.mark.parametrize("value", ("", "x" * 129, "a b", "é", "a\nb"))
def test_ids_invalid(value: str) -> None:
    with rejected("InvalidParameterValue"):
        check(msg(group_id=value, deduplication_id="d"), fifo=True)
    with rejected("InvalidParameterValue"):
        check(msg(group_id="g", deduplication_id=value), fifo=True)
    with rejected("InvalidParameter"):
        check(msg(group_id=value, deduplication_id="d"), fifo=True, topic=True)


def test_batch_entry_count() -> None:
    check_batch([entry(f"e{i}") for i in range(10)])
    with rejected("EmptyBatchRequest"):
        check_batch([])
    with rejected("TooManyEntriesInBatchRequest"):
        check_batch([entry(f"e{i}") for i in range(11)])
    with rejected("TooManyEntriesInBatchRequest"):
        check_batch([entry(f"e{i}") for i in range(11)], topic=True)


def test_batch_ids_distinct() -> None:
    with rejected("BatchEntryIdsNotDistinct"):
        check_batch([entry("a"), entry("a")])


@pytest.mark.parametrize("entry_id", ("a", "A-z_9", "x" * 80))
def test_batch_entry_id_valid(entry_id: str) -> None:
    check_batch([entry(entry_id)])


@pytest.mark.parametrize("entry_id", ("", "x" * 81, "a b", "a.b", "é"))
def test_batch_entry_id_invalid(entry_id: str) -> None:
    with rejected("InvalidBatchEntryId"):
        check_batch([entry(entry_id)])


def test_batch_total_size() -> None:
    half = limits.MAX_SQS_MESSAGE_BYTES // 2
    check_batch([entry("a", "x" * half), entry("b", "x" * half)])
    with rejected("BatchRequestTooLong"):
        check_batch([entry("a", "x" * half), entry("b", "x" * (half + 1))])


def test_batch_total_size_topic() -> None:
    half = limits.MAX_SNS_MESSAGE_BYTES // 2
    with rejected("BatchRequestTooLong"):
        check_batch([entry("a", "x" * half), entry("b", "x" * (half + 1))], topic=True)


def test_batch_validates_each_message() -> None:
    with rejected("MissingParameter"):
        check_batch([entry("a", deduplication_id="d")], fifo=True)


@pytest.mark.parametrize(
    "name",
    ("a", "orders", "A_b-9", "x" * 80),
)
def test_queue_name_valid(name: str) -> None:
    limits.validate_queue_name(name, fifo=False)


@pytest.mark.parametrize("name", ("", "x" * 81, "a b", "a.b", "é", "a.fifo"))
def test_queue_name_invalid_standard(name: str) -> None:
    with rejected("InvalidParameterValue"):
        limits.validate_queue_name(name, fifo=False)


def test_fifo_queue_name() -> None:
    limits.validate_queue_name("a.fifo", fifo=True)
    limits.validate_queue_name("x" * 75 + ".fifo", fifo=True)
    for bad in ("a", ".fifo", "x" * 76 + ".fifo", "a b.fifo"):
        with rejected("InvalidParameterValue"):
            limits.validate_queue_name(bad, fifo=True)


@pytest.mark.parametrize("name", ("a", "events", "x" * 256))
def test_topic_name_valid(name: str) -> None:
    limits.validate_topic_name(name, fifo=False)


@pytest.mark.parametrize("name", ("", "x" * 257, "a b", "a.b", "a.fifo"))
def test_topic_name_invalid_standard(name: str) -> None:
    with rejected("InvalidParameter"):
        limits.validate_topic_name(name, fifo=False)


def test_fifo_topic_name() -> None:
    limits.validate_topic_name("a.fifo", fifo=True)
    limits.validate_topic_name("x" * 251 + ".fifo", fifo=True)
    for bad in ("a", ".fifo", "x" * 252 + ".fifo"):
        with rejected("InvalidParameter"):
            limits.validate_topic_name(bad, fifo=True)
