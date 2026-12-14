import string
from collections.abc import Mapping
from contextlib import AbstractContextManager

import pytest
from faststream.exceptions import SetupError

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


def valid_policy(policy: Mapping[str, object], scope: str = "MessageAttributes") -> None:
    limits.validate_filter_policy(policy, scope)


def invalid_policy(
    policy: Mapping[str, object], match: str, scope: str = "MessageAttributes"
) -> None:
    with pytest.raises(SetupError, match=match):
        limits.validate_filter_policy(policy, scope)


@pytest.mark.parametrize(
    ("name", "value"),
    (
        ("MAX_FILTER_POLICY_KEYS", 5),
        ("MAX_FILTER_POLICY_COMBINATIONS", 150),
        ("MAX_FILTER_POLICY_BYTES", 262_144),
        ("MAX_FILTER_NUMERIC", 1_000_000_000),
        ("MAX_FILTER_NUMERIC_DECIMALS", 5),
        ("MAX_FILTER_WILDCARDS", 3),
        ("MAX_FILTER_WILDCARD_COMPLEXITY", 100),
    ),
)
def test_filter_constants(name: str, value: int) -> None:
    assert getattr(limits, name) == value


@pytest.mark.parametrize("scope", ("MessageAttributes", "MessageBody"))
def test_filter_policy_scope_is_accepted(scope: str) -> None:
    valid_policy({"k": ["a"]}, scope)


@pytest.mark.parametrize("scope", ("", "messageattributes", "Body", "MessageBody "))
def test_filter_policy_scope_is_refused(scope: str) -> None:
    invalid_policy({"k": ["a"]}, "scope", scope)


def test_filter_policy_is_not_empty() -> None:
    invalid_policy({}, "filter_policy=None")


def test_filter_policy_is_an_object() -> None:
    with pytest.raises(SetupError, match="JSON object"):
        limits.validate_filter_policy(["a"], "MessageAttributes")  # type: ignore[arg-type]


def test_filter_policy_is_serializable() -> None:
    invalid_policy({"k": [object()]}, "serializable")


def test_filter_policy_key_limit() -> None:
    valid_policy({f"k{i}": ["a"] for i in range(limits.MAX_FILTER_POLICY_KEYS)})
    invalid_policy(
        {f"k{i}": ["a"] for i in range(limits.MAX_FILTER_POLICY_KEYS + 1)}, "keys"
    )


def test_filter_policy_key_limit_counts_leaf_keys_when_nested() -> None:
    nested = {"a": {f"k{i}": ["x"] for i in range(5)}}
    valid_policy(nested, "MessageBody")
    invalid_policy({"a": {f"k{i}": ["x"] for i in range(6)}}, "keys", "MessageBody")
    # Two parents with three leaves each are six leaf keys.
    invalid_policy(
        {
            "a": {f"k{i}": ["x"] for i in range(3)},
            "b": {f"j{i}": ["x"] for i in range(3)},
        },
        "keys",
        "MessageBody",
    )


def test_filter_policy_key_limit_counts_one_or_branch_at_a_time() -> None:
    valid_policy({
        "a": ["1"],
        "b": ["1"],
        "c": ["1"],
        "$or": [{"d": ["1"], "e": ["1"]}, {"f": ["1"]}],
    })
    invalid_policy(
        {
            "a": ["1"],
            "b": ["1"],
            "c": ["1"],
            "$or": [{"d": ["1"], "e": ["1"], "f": ["1"]}, {"g": ["1"]}],
        },
        "keys",
    )


def test_filter_policy_combination_limit() -> None:
    valid_policy({"a": ["x"] * 10, "b": ["x"] * 15})
    invalid_policy({"a": ["x"] * 10, "b": ["x"] * 15, "c": ["x", "y"]}, "combinations")
    invalid_policy({"a": ["x"] * 151}, "combinations")
    valid_policy({"a": ["x"] * 150})


def test_filter_policy_combination_limit_multiplies_nesting_level() -> None:
    # The AWS example: 4 values at level 3, 3 values at level 2 make 72.
    aws_example = {
        "a": {"b": {"c": ["1", "2", "3", "4"]}},
        "d": {"e": ["1", "2", "3"]},
    }
    valid_policy(aws_example, "MessageBody")
    # 5 values at level 3 and 5 at level 2 make 150 ...
    valid_policy({"a": {"b": {"c": ["x"] * 5}}, "d": {"e": ["x"] * 5}}, "MessageBody")
    # ... and 5 at level 3 with 6 at level 2 make 180.
    invalid_policy(
        {"a": {"b": {"c": ["x"] * 5}}, "d": {"e": ["x"] * 6}},
        "combinations",
        "MessageBody",
    )


def test_filter_policy_combination_limit_sums_or_branches() -> None:
    # The AWS example makes 7.
    policy = {
        "source": ["aws.cloudwatch"],
        "$or": [
            {"metricName": ["CPUUtilization", "ReadLatency"]},
            {
                "metricType": ["MetricType"],
                "$or": [{"metricId": [1234, 4321]}, {"spaceId": [1000, 2000, 3000]}],
            },
        ],
    }
    valid_policy(policy)
    # 75 + 75 is 150, 76 + 75 is 151.
    valid_policy({"$or": [{"a": ["x"] * 75}, {"b": ["x"] * 75}]})
    invalid_policy({"$or": [{"a": ["x"] * 76}, {"b": ["x"] * 75}]}, "combinations")


def test_filter_policy_combination_limit_of_nested_or_example() -> None:
    # The AWS example makes 32 ((2 * 2 * 2) four times); two more values in `type` make 48.
    policy = {
        "$or": [{"metricName": ["a", "b"]}, {"namespace": ["c", "d"]}],
        "detail": {
            "scope": ["Service"],
            "$or": [{"source": ["x"]}, {"type": ["y"]}],
        },
    }
    valid_policy(policy, "MessageBody")


def test_filter_policy_size_limit() -> None:
    overhead = len('{"k":[""]}')
    valid_policy({"k": ["a" * (limits.MAX_FILTER_POLICY_BYTES - overhead)]})
    invalid_policy(
        {"k": ["a" * (limits.MAX_FILTER_POLICY_BYTES - overhead + 1)]}, "bytes"
    )


def test_filter_policy_size_counts_utf8_bytes() -> None:
    overhead = len('{"k":[""]}')
    valid_policy({"k": ["\u00e9" * ((limits.MAX_FILTER_POLICY_BYTES - overhead) // 2)]})
    invalid_policy(
        {"k": ["\u00e9" * ((limits.MAX_FILTER_POLICY_BYTES - overhead) // 2 + 1)]},
        "bytes",
    )


def test_filter_policy_attributes_scope_takes_no_nesting() -> None:
    invalid_policy({"a": {"b": ["x"]}}, "nested")
    valid_policy({"a": {"b": ["x"]}}, "MessageBody")


def test_filter_policy_attributes_scope_takes_no_nesting_in_or_branch() -> None:
    invalid_policy({"$or": [{"a": {"b": ["x"]}}, {"c": ["y"]}]}, "nested")


def test_filter_policy_empty_nested_object_is_refused() -> None:
    invalid_policy({"a": {}}, "at least one key", "MessageBody")


@pytest.mark.parametrize("rules", ("a", 1, None, True))
def test_filter_policy_values_are_arrays(rules: object) -> None:
    invalid_policy({"k": rules}, "array")


def test_filter_policy_array_is_not_empty() -> None:
    invalid_policy({"k": []}, "not empty")


@pytest.mark.parametrize(
    "rule",
    (
        "a",
        "",
        1,
        -1.5,
        True,
        False,
        None,
        {"prefix": "a"},
        {"suffix": "a"},
        {"equals-ignore-case": "A"},
        {"exists": True},
        {"exists": False},
        {"wildcard": "a*"},
        {"anything-but": "a"},
        {"anything-but": 1},
        {"anything-but": ["a", "b"]},
        {"anything-but": [1, 2]},
        {"anything-but": {"prefix": "a"}},
        {"anything-but": {"suffix": "a"}},
        {"anything-but": {"wildcard": "a*"}},
        {"numeric": ["=", 1]},
        {"numeric": ["<", 1]},
        {"numeric": ["<=", 1]},
        {"numeric": [">", 1]},
        {"numeric": [">=", 1]},
        {"numeric": [">", 1, "<", 2]},
        {"numeric": [">=", 1, "<=", 2]},
        {"numeric": [">", 1, "<=", 1.5]},
        {"cidr": "10.0.0.0/24"},
        {"cidr": "2001:db8::/32"},
    ),
)
def test_filter_policy_rule_is_accepted(rule: object) -> None:
    valid_policy({"k": [rule]}, "MessageBody")


@pytest.mark.parametrize(
    ("rule", "match"),
    (
        ([], "string, a number"),
        ([1], "string, a number"),
        ({}, "exactly one operator"),
        ({"prefix": "a", "suffix": "b"}, "exactly one operator"),
        ({"prefix": 1}, "prefix"),
        ({"prefix": None}, "prefix"),
        ({"suffix": ["a"]}, "suffix"),
        ({"equals-ignore-case": 1}, "equals-ignore-case"),
        ({"exists": "true"}, "exists"),
        ({"exists": 1}, "exists"),
        ({"wildcard": 1}, "wildcard"),
        ({"wildcard": "*a*b*c*"}, "at most 3"),
        ({"anything-but": []}, "at least one"),
        ({"anything-but": [[1]]}, "strings or numbers"),
        ({"anything-but": [True]}, "strings or numbers"),
        ({"anything-but": [None]}, "strings or numbers"),
        ({"anything-but": {}}, "one of"),
        ({"anything-but": {"exists": True}}, "prefix, a suffix"),
        ({"anything-but": {"prefix": 1}}, "prefix, a suffix"),
        ({"anything-but": {"prefix": "a", "suffix": "b"}}, "one of"),
        ({"anything-but": {"wildcard": 1}}, "wildcard"),
        ({"numeric": []}, "numeric"),
        ({"numeric": "="}, "numeric"),
        ({"numeric": ["="]}, "numeric"),
        ({"numeric": ["=", 1, "<"]}, "numeric"),
        ({"numeric": ["=", 1, "<", 2, ">"]}, "numeric"),
        ({"numeric": ["!=", 1]}, "unknown numeric operator"),
        ({"numeric": [1, 1]}, "unknown numeric operator"),
        ({"numeric": ["=", "1"]}, "a number"),
        ({"numeric": ["=", True]}, "a number"),
        ({"numeric": ["=", None]}, "a number"),
        ({"numeric": ["=", float("inf")]}, "a number"),
        ({"numeric": ["=", 1, "<", 2]}, "range"),
        ({"numeric": ["<", 1, ">", 0]}, "range"),
        ({"numeric": [">", 1, ">", 2]}, "range"),
        ({"numeric": ["<", 1, "<", 2]}, "range"),
        ({"numeric": [">", 2, "<", 1]}, "below its top"),
        ({"numeric": [">", 1, "<", 1]}, "below its top"),
        ({"numeric": [">=", 1, "<=", 1]}, "below its top"),
        ({"cidr": 1}, "cidr"),
        ({"cidr": "10.0.0.0"}, "cidr"),
        ({"cidr": "10.0.0.0/33"}, "cidr"),
        ({"cidr": "host/24"}, "cidr"),
        ({"cidr": "10.0.0.1/24"}, "cidr"),
        ({"regex": "a"}, "unknown operator"),
        ({"Prefix": "a"}, "unknown operator"),
    ),
)
def test_filter_policy_rule_is_refused(rule: object, match: str) -> None:
    invalid_policy({"k": [rule]}, match, "MessageBody")


def test_filter_policy_error_names_the_field() -> None:
    invalid_policy({"a": ["x"], "b": [{"nope": 1}]}, r"policy\.b")
    invalid_policy({"a": {"b": [{"nope": 1}]}}, r"policy\.a\.b", "MessageBody")
    invalid_policy({"$or": [{"a": ["x"]}, {"b": []}]}, r"policy\.\$or\[1\]\.b")


def test_filter_policy_numeric_range_limit() -> None:
    valid_policy({
        "k": [
            {
                "numeric": [
                    ">=",
                    -limits.MAX_FILTER_NUMERIC,
                    "<=",
                    limits.MAX_FILTER_NUMERIC,
                ]
            }
        ]
    })
    invalid_policy({"k": [{"numeric": ["<", limits.MAX_FILTER_NUMERIC + 1]}]}, "within")
    invalid_policy({"k": [{"numeric": [">", -limits.MAX_FILTER_NUMERIC - 1]}]}, "within")
    invalid_policy({"k": [{"numeric": ["=", 1e12]}]}, "within")


def test_filter_policy_numeric_decimal_limit() -> None:
    valid_policy({"k": [{"numeric": ["=", 0.00001]}]})
    valid_policy({"k": [{"numeric": ["=", 301.5]}]})
    valid_policy({"k": [{"numeric": ["=", 1e3]}]})
    invalid_policy({"k": [{"numeric": ["=", 0.000001]}]}, "decimal")
    invalid_policy({"k": [{"numeric": ["=", 1.234567]}]}, "decimal")


def test_filter_policy_wildcard_limit() -> None:
    valid_policy({"k": [{"wildcard": "*a*b*"}]})
    valid_policy({"k": [{"wildcard": "a\\*b\\*c\\*d\\*e"}]})
    invalid_policy({"k": [{"wildcard": "*a*b*c*"}]}, "at most 3")
    invalid_policy({"k": [{"anything-but": {"wildcard": "*a*b*c*"}}]}, "at most 3")


def test_filter_policy_wildcard_complexity_limit() -> None:
    # A field costs the points of its patterns times their number; three stars cost 9 points.
    # Two such patterns cost 18 * 2 = 36; five fields of one would be 5 * 36 = 180.
    one_field = {"wildcard": "*a*b*"}
    valid_policy({"k": [one_field, one_field], "j": [one_field, one_field]})
    invalid_policy(
        {f"k{i}": [one_field, one_field] for i in range(3)},
        "points",
    )
    # A single star is one point: 5 fields of 20 patterns cost 5 * 20 * 20 = 2000.
    valid_policy({"k": [{"wildcard": f"*{i}"} for i in range(10)]})
    invalid_policy({"k": [{"wildcard": f"*{i}"} for i in range(11)]}, "points")


def test_filter_policy_or_is_a_group_of_objects() -> None:
    valid_policy({"$or": [{"a": ["x"]}, {"b": ["y"]}]})
    valid_policy({"s": ["x"], "$or": [{"a": ["x"]}, {"b": ["y"]}]})


def test_filter_policy_lone_or_is_a_plain_field_and_fails_as_one() -> None:
    invalid_policy({"$or": [{"a": ["x"]}]}, "at least two objects")
    invalid_policy({"$or": [{"numeric": 123}, {"prefix": "abc"}]}, "numeric")


def test_filter_policy_or_branch_is_not_empty() -> None:
    invalid_policy({"$or": [{"a": ["x"]}, {}]}, "at least one key")


def test_filter_policy_or_branches_are_checked() -> None:
    invalid_policy({"$or": [{"a": ["x"]}, {"b": ["x", {"prefix": 1}]}]}, "prefix")
