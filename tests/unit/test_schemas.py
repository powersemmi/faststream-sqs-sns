import json
from dataclasses import FrozenInstanceError
from typing import Any

import pytest
from faststream.exceptions import SetupError

from faststream_sqs_sns.schemas import (
    FilterPolicy,
    RedrivePolicy,
    SnsTopic,
    SqsQueue,
    is_queue_arn,
    is_topic_arn,
    partition_for_region,
    queue_arn_parts,
    topic_arn,
    topic_arn_parts,
)

QUEUE_ARN = "arn:aws:sqs:eu-west-1:123456789012:orders"
QUEUE_URL = "https://sqs.eu-west-1.amazonaws.com/123456789012/orders"
TOPIC_ARN = "arn:aws:sns:eu-west-1:123456789012:events"


def test_queue_defaults() -> None:
    queue = SqsQueue("orders")

    assert queue.name == "orders"
    assert queue.declare is False
    assert queue.fifo is False
    assert queue.visibility_timeout is None
    assert queue.wait_time == 20
    assert queue.max_messages == 10
    assert queue.redrive is None
    assert queue.attributes == {}


def test_queue_is_frozen_and_options_are_keyword_only() -> None:
    queue = SqsQueue("orders")

    with pytest.raises(AttributeError):
        queue.name = "other"  # type: ignore[misc]
    with pytest.raises(TypeError):
        SqsQueue("orders", True)  # type: ignore[call-arg]


def test_queue_attributes_default_is_not_shared() -> None:
    first = SqsQueue("a")
    second = SqsQueue("b")

    assert first.attributes is not second.attributes


@pytest.mark.parametrize(
    "kwargs",
    (
        {"wait_time": -1},
        {"wait_time": 21},
        {"max_messages": 0},
        {"max_messages": 11},
        {"visibility_timeout": -1},
        {"visibility_timeout": 43201},
    ),
)
def test_queue_range_violations(kwargs: dict[str, int]) -> None:
    with pytest.raises(SetupError):
        SqsQueue("orders", **kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "kwargs",
    (
        {"wait_time": 0},
        {"wait_time": 20},
        {"max_messages": 1},
        {"max_messages": 10},
        {"visibility_timeout": 0},
        {"visibility_timeout": 43200},
    ),
)
def test_queue_range_bounds_are_accepted(kwargs: dict[str, int]) -> None:
    SqsQueue("orders", **kwargs)  # type: ignore[arg-type]


def test_queue_empty_name() -> None:
    with pytest.raises(SetupError):
        SqsQueue("")


@pytest.mark.parametrize(
    ("name", "fifo", "expected"),
    (
        ("orders", None, False),
        ("orders.fifo", None, True),
        ("orders.fifo", True, True),
        ("orders", False, False),
        ("orders", True, "error"),
        ("orders.fifo", False, "error"),
        (QUEUE_URL + ".fifo", None, True),
        (QUEUE_ARN + ".fifo", None, True),
        (QUEUE_ARN, True, "error"),
    ),
)
def test_queue_fifo_resolution(
    name: str, fifo: bool | None, expected: bool | str
) -> None:
    if expected == "error":
        with pytest.raises(SetupError):
            SqsQueue(name, fifo=fifo)
    else:
        assert SqsQueue(name, fifo=fifo).fifo is expected


def test_queue_name_forms() -> None:
    name = SqsQueue("orders")
    url = SqsQueue(QUEUE_URL)
    local = SqsQueue("http://localhost:4566/000000000000/orders/")
    arn = SqsQueue(QUEUE_ARN)

    assert [q.queue_name for q in (name, url, local, arn)] == ["orders"] * 4
    assert [q.is_url for q in (name, url, local, arn)] == [False, True, True, False]
    assert [q.is_arn for q in (name, url, local, arn)] == [False, False, False, True]


def test_queue_account_id() -> None:
    assert SqsQueue("orders").account_id is None
    assert SqsQueue(QUEUE_URL).account_id == "123456789012"
    assert (
        SqsQueue("http://localhost:4566/000000000000/orders").account_id == "000000000000"
    )
    assert SqsQueue(QUEUE_ARN).account_id == "123456789012"
    assert SqsQueue("http://localhost:4566/orders").account_id is None


def test_queue_with_prefix_only_for_names() -> None:
    assert SqsQueue("orders").with_prefix("dev-").name == "dev-orders"
    assert SqsQueue(QUEUE_URL).with_prefix("dev-").name == QUEUE_URL
    assert SqsQueue(QUEUE_ARN).with_prefix("dev-").name == QUEUE_ARN


def test_queue_with_prefix_keeps_options() -> None:
    queue = SqsQueue("orders.fifo", declare=True, wait_time=5, attributes={"a": "1"})

    prefixed = queue.with_prefix("dev-")

    assert prefixed.name == "dev-orders.fifo"
    assert prefixed.fifo is True
    assert prefixed.declare is True
    assert prefixed.wait_time == 5
    assert prefixed.attributes == {"a": "1"}


def test_queue_with_empty_prefix_returns_self() -> None:
    queue = SqsQueue("orders")

    assert queue.with_prefix("") is queue


def test_queue_declare_attributes_standard() -> None:
    assert SqsQueue(
        "orders", attributes={"MessageRetentionPeriod": "60"}
    ).declare_attributes() == {
        "MessageRetentionPeriod": "60",
        "ReceiveMessageWaitTimeSeconds": "20",
    }


def test_queue_declare_attributes_fifo_and_visibility() -> None:
    attributes = SqsQueue(
        "orders.fifo", visibility_timeout=45, wait_time=0
    ).declare_attributes()

    assert attributes == {
        "FifoQueue": "true",
        "VisibilityTimeout": "45",
        "ReceiveMessageWaitTimeSeconds": "0",
    }


def test_queue_typed_fields_win_over_attributes() -> None:
    queue = SqsQueue(
        "orders",
        visibility_timeout=30,
        wait_time=7,
        attributes={"VisibilityTimeout": "1", "ReceiveMessageWaitTimeSeconds": "1"},
    )

    assert queue.declare_attributes() == {
        "VisibilityTimeout": "30",
        "ReceiveMessageWaitTimeSeconds": "7",
    }


def test_queue_declare_attributes_redrive() -> None:
    queue = SqsQueue("orders", redrive=RedrivePolicy("dlq", 3))

    attributes = queue.declare_attributes("arn:aws:sqs:eu-west-1:123456789012:dlq")

    assert json.loads(attributes["RedrivePolicy"]) == {
        "deadLetterTargetArn": "arn:aws:sqs:eu-west-1:123456789012:dlq",
        "maxReceiveCount": 3,
    }


def test_queue_redrive_without_arn_is_an_error() -> None:
    with pytest.raises(ValueError, match="dead_letter_arn"):
        SqsQueue("orders", redrive=RedrivePolicy("dlq", 3)).declare_attributes()


def test_queue_content_based_deduplication() -> None:
    assert SqsQueue("a.fifo").content_based_deduplication is False
    assert SqsQueue(
        "a.fifo", attributes={"ContentBasedDeduplication": "true"}
    ).content_based_deduplication
    assert not SqsQueue(
        "a.fifo", attributes={"ContentBasedDeduplication": "false"}
    ).content_based_deduplication


def test_redrive_policy_range() -> None:
    RedrivePolicy("dlq", 1)
    RedrivePolicy("dlq", 1000)
    for bad in (0, -1, 1001):
        with pytest.raises(SetupError):
            RedrivePolicy("dlq", bad)


def test_redrive_policy_dead_letter_queue_schema() -> None:
    assert RedrivePolicy("dlq", 2).dead_letter_queue_schema == SqsQueue("dlq")
    queue = SqsQueue("dlq.fifo", declare=True)
    assert RedrivePolicy(queue, 2).dead_letter_queue_schema is queue


def test_redrive_policy_is_frozen() -> None:
    with pytest.raises(AttributeError):
        RedrivePolicy("dlq", 2).max_receive_count = 3  # type: ignore[misc]


def test_topic_defaults_and_forms() -> None:
    topic = SnsTopic("events")

    assert topic.declare is False
    assert topic.fifo is False
    assert topic.attributes == {}
    assert topic.topic_name == "events"
    assert topic.is_arn is False
    arn = SnsTopic(TOPIC_ARN)
    assert arn.topic_name == "events"
    assert arn.is_arn is True


@pytest.mark.parametrize(
    ("name", "fifo", "expected"),
    (
        ("events", None, False),
        ("events.fifo", None, True),
        ("events.fifo", True, True),
        ("events", True, "error"),
        ("events.fifo", False, "error"),
        (TOPIC_ARN + ".fifo", None, True),
    ),
)
def test_topic_fifo_resolution(
    name: str, fifo: bool | None, expected: bool | str
) -> None:
    if expected == "error":
        with pytest.raises(SetupError):
            SnsTopic(name, fifo=fifo)
    else:
        assert SnsTopic(name, fifo=fifo).fifo is expected


def test_topic_empty_name() -> None:
    with pytest.raises(SetupError):
        SnsTopic("")


def test_topic_with_prefix_only_for_names() -> None:
    assert SnsTopic("events").with_prefix("dev-").name == "dev-events"
    assert SnsTopic(TOPIC_ARN).with_prefix("dev-").name == TOPIC_ARN
    topic = SnsTopic("events")
    assert topic.with_prefix("") is topic


def test_topic_declare_attributes() -> None:
    assert SnsTopic("events", attributes={"DisplayName": "x"}).declare_attributes() == {
        "DisplayName": "x"
    }
    assert SnsTopic(
        "events.fifo", attributes={"ContentBasedDeduplication": "true"}
    ).declare_attributes() == {"ContentBasedDeduplication": "true", "FifoTopic": "true"}


def test_topic_content_based_deduplication() -> None:
    assert not SnsTopic("a.fifo").content_based_deduplication
    assert SnsTopic(
        "a.fifo", attributes={"ContentBasedDeduplication": "true"}
    ).content_based_deduplication


def test_arn_predicates() -> None:
    assert is_topic_arn(TOPIC_ARN)
    assert is_topic_arn("arn:aws-cn:sns:cn-north-1:123456789012:t")
    assert not is_topic_arn(QUEUE_ARN)
    assert not is_topic_arn("events")
    assert is_queue_arn(QUEUE_ARN)
    assert is_queue_arn("arn:aws-us-gov:sqs:us-gov-west-1:123456789012:q")
    assert not is_queue_arn(TOPIC_ARN)
    assert not is_queue_arn("orders")


@pytest.mark.parametrize(
    ("region", "partition"),
    (
        ("us-east-1", "aws"),
        ("eu-west-1", "aws"),
        ("cn-north-1", "aws-cn"),
        ("cn-northwest-1", "aws-cn"),
        ("us-gov-west-1", "aws-us-gov"),
        ("us-gov-east-1", "aws-us-gov"),
    ),
)
def test_partition_for_region(region: str, partition: str) -> None:
    assert partition_for_region(region) == partition


def test_topic_arn_builder() -> None:
    assert topic_arn("eu-west-1", "123456789012", "events") == TOPIC_ARN
    assert (
        topic_arn("cn-north-1", "123456789012", "events")
        == "arn:aws-cn:sns:cn-north-1:123456789012:events"
    )


def test_arn_parts() -> None:
    assert queue_arn_parts(QUEUE_ARN) == ("aws", "eu-west-1", "123456789012", "orders")
    assert topic_arn_parts(TOPIC_ARN) == ("aws", "eu-west-1", "123456789012", "events")


@pytest.mark.parametrize(
    "bad",
    (
        "orders",
        TOPIC_ARN,
        "arn:aws:sqs:eu-west-1:123456789012",
        "arn:aws:sqs:eu-west-1::orders",
    ),
)
def test_queue_arn_parts_malformed(bad: str) -> None:
    with pytest.raises(SetupError):
        queue_arn_parts(bad)


@pytest.mark.parametrize(
    "bad", ("events", QUEUE_ARN, "arn:aws:sns:eu-west-1:123456789012")
)
def test_topic_arn_parts_malformed(bad: str) -> None:
    with pytest.raises(SetupError):
        topic_arn_parts(bad)


def test_malformed_arn_schema_is_a_setup_error() -> None:
    with pytest.raises(SetupError):
        SqsQueue("arn:aws:sqs:eu-west-1:orders")
    with pytest.raises(SetupError):
        SnsTopic("arn:aws:sns:eu-west-1:events")


def test_filter_policy_defaults_to_the_attributes_scope() -> None:
    policy = FilterPolicy({"kind": ["a"]})
    assert policy.scope == "MessageAttributes"
    assert policy.document == '{"kind":["a"]}'


def test_filter_policy_body_scope_takes_nested_keys() -> None:
    policy = FilterPolicy({"order": {"kind": ["a"]}}, scope="MessageBody")
    assert policy.scope == "MessageBody"


def test_filter_policy_document_is_taken_at_construction() -> None:
    raw: dict[str, Any] = {"kind": ["a"]}
    policy = FilterPolicy(raw)
    raw["kind"].append("b")
    # what was validated is what is sent
    assert policy.document == '{"kind":["a"]}'
    assert policy.policy == {"kind": ["a"]}


def test_filter_policy_is_frozen_and_hashable() -> None:
    policy = FilterPolicy({"kind": ["a"]})
    with pytest.raises(FrozenInstanceError):
        policy.scope = "MessageBody"  # type: ignore[misc]
    assert policy == FilterPolicy({"kind": ["a"]})
    assert hash(policy) == hash(FilterPolicy({"kind": ["a"]}))


@pytest.mark.parametrize(
    ("policy", "scope"),
    (
        ({"order": {"kind": ["a"]}}, "MessageAttributes"),
        ({"kind": ["a"]}, "Body"),
        ({}, "MessageAttributes"),
    ),
)
def test_filter_policy_violations_are_refused(policy: dict[str, Any], scope: str) -> None:
    with pytest.raises(SetupError):
        FilterPolicy(policy, scope=scope)  # type: ignore[arg-type]
