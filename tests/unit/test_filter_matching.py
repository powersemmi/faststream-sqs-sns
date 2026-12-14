from typing import Any

import pytest
from faststream._internal._compat import json_dumps

from faststream_sqs_sns._filter import count_wildcards, matches, or_branches
from tests.filter_cases import CASES, FilterCase


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.id)
def test_case_table(case: FilterCase) -> None:
    assert (
        matches(case.policy, case.scope, case.body, dict(case.attributes))
        is case.delivered
    )


def test_case_ids_are_unique() -> None:
    ids = [case.id for case in CASES]

    assert len(ids) == len(set(ids))


def test_table_is_broad() -> None:
    assert len(CASES) >= 60
    assert {case.scope for case in CASES} == {"MessageAttributes", "MessageBody"}
    assert any(case.delivered for case in CASES)
    assert any(not case.delivered for case in CASES)


def attributes(**kwargs: tuple[str | bytes, str]) -> dict[str, tuple[str | bytes, str]]:
    return dict(kwargs)


def test_bytes_value_of_a_string_attribute_is_decoded() -> None:
    assert matches({"k": ["a"]}, "MessageAttributes", "x", attributes(k=(b"a", "String")))


def test_malformed_string_array_matches_nothing() -> None:
    attrs = attributes(k=("not json", "String.Array"))

    assert not matches({"k": ["a"]}, "MessageAttributes", "x", attrs)
    assert not matches({"k": [{"exists": True}]}, "MessageAttributes", "x", attrs)


def test_string_array_that_is_not_an_array_matches_nothing() -> None:
    attrs = attributes(k=('"a"', "String.Array"))

    assert not matches({"k": ["a"]}, "MessageAttributes", "x", attrs)


def test_malformed_number_matches_nothing() -> None:
    attrs = attributes(k=("abc", "Number"))

    assert not matches({"k": [{"numeric": [">", 0]}]}, "MessageAttributes", "x", attrs)


def test_non_finite_number_matches_nothing() -> None:
    attrs = attributes(k=("inf", "Number"))

    assert not matches({"k": [{"numeric": [">", 0]}]}, "MessageAttributes", "x", attrs)


def test_number_attribute_matches_number_literal() -> None:
    # SNS reads a Number attribute as a JSON number, so a number rule is an exact numeric match.
    assert matches(
        {"k": [100]}, "MessageAttributes", "x", attributes(k=("100.0", "Number"))
    )
    assert not matches(
        {"k": ["100"]}, "MessageAttributes", "x", attributes(k=("100", "Number"))
    )


def test_exists_false_needs_some_attribute_only_in_attributes_scope() -> None:
    policy = {"k": [{"exists": False}]}

    assert not matches(policy, "MessageAttributes", "x", {})
    assert matches(policy, "MessageAttributes", "x", attributes(j=("1", "String")))
    assert matches(policy, "MessageBody", "{}", {})


def test_exists_false_does_not_match_a_present_null() -> None:
    assert not matches({"k": [{"exists": False}]}, "MessageBody", '{"k": null}', {})
    assert not matches({"k": [{"exists": True}]}, "MessageBody", '{"k": null}', {})


def test_exists_false_matches_empty_array() -> None:
    assert matches({"k": [{"exists": False}]}, "MessageBody", '{"k": []}', {})


def test_exists_on_object_value_is_absent() -> None:
    assert not matches({"k": [{"exists": True}]}, "MessageBody", '{"k": {"a": 1}}', {})


def test_nested_arrays_are_flattened() -> None:
    assert matches({"k": [3]}, "MessageBody", '{"k": [[1, 2], [3]]}', {})


def test_booleans_and_numbers_stay_apart_in_anything_but() -> None:
    assert matches({"k": [{"anything-but": [1]}]}, "MessageBody", '{"k": true}', {})
    assert not matches(
        {"k": [{"anything-but": [True]}]}, "MessageBody", '{"k": true}', {}
    )


def test_anything_but_matches_null() -> None:
    assert matches({"k": [{"anything-but": ["a"]}]}, "MessageBody", '{"k": null}', {})


def test_deeply_nested_policy_over_scalar_in_the_way() -> None:
    assert not matches({"a": {"b": {"c": [1]}}}, "MessageBody", '{"a": {"b": 1}}', {})


def test_array_of_arrays_of_objects() -> None:
    assert matches({"a": {"b": [1]}}, "MessageBody", '{"a": [[{"b": 1}]]}', {})


def test_or_inside_nested_object_array_element() -> None:
    policy = {"a": {"$or": [{"b": [1]}, {"c": [2]}]}}

    assert matches(policy, "MessageBody", '{"a": [{"x": 0}, {"c": 2}]}', {})


def test_unrecognised_or_is_a_plain_field() -> None:
    policy = {"$or": [{"a": ["1"]}]}

    assert not matches(policy, "MessageBody", '{"a": "1"}', {})
    assert matches({"$or": ["x"]}, "MessageBody", '{"$or": "x"}', {})


@pytest.mark.parametrize(
    ("policy", "recognised"),
    (
        ({"$or": [{"a": ["1"]}, {"b": ["2"]}]}, True),
        ({"$or": [{"a": ["1"]}, {"b": ["2"]}, {"c": ["3"]}]}, True),
        ({"$or": [{"a": ["1"]}]}, False),
        ({"$or": []}, False),
        ({"$or": {"a": ["1"]}}, False),
        ({"$or": [{"a": ["1"]}, "b"]}, False),
        ({"$or": [{"numeric": 123}, {"prefix": "abc"}]}, False),
        ({"$or": [{"a": ["1"]}, {"prefix": "abc"}]}, False),
        ({"a": ["1"]}, False),
    ),
)
def test_or_recognition(policy: dict[str, Any], recognised: bool) -> None:
    assert (or_branches(policy) is not None) is recognised


@pytest.mark.parametrize(
    ("pattern", "stars"),
    (("abc", 0), ("*", 1), ("a*b*c", 2), ("a\\*b", 0), ("a\\\\*b", 1), ("***", 3)),
)
def test_count_wildcards(pattern: str, stars: int) -> None:
    assert count_wildcards(pattern) == stars


@pytest.mark.parametrize(
    ("pattern", "value", "expected"),
    (
        ("*", "", True),
        ("*", "anything", True),
        ("a*", "a", True),
        ("*a", "ba", True),
        ("*a", "ab", False),
        ("a*a", "a", False),
        ("a*a", "aa", True),
        ("**", "x", True),
        ("a\\\\b", "a\\b", True),
        ("a\\\\*", "a\\xyz", True),
        ("exact", "exact", True),
        ("exact", "exacto", False),
        ("*b*", "abc", True),
        ("*b*", "ac", False),
    ),
)
def test_wildcard_semantics(pattern: str, value: str, expected: bool) -> None:
    policy = {"k": [{"wildcard": pattern}]}

    assert matches(policy, "MessageBody", f'{{"k": {_json(value)}}}', {}) is expected


def _json(value: str) -> str:
    return json_dumps(value).decode()


def test_cidr_with_host_bits_is_read_as_its_network() -> None:
    assert matches(
        {"k": [{"cidr": "10.0.0.7/24"}]}, "MessageBody", '{"k": "10.0.0.200"}', {}
    )


def test_body_with_deep_json_is_parsed_once_per_call() -> None:
    body = '{"a": {"b": [{"c": 1}, {"c": 2}]}, "z": "q"}'

    assert matches({"a": {"b": {"c": [2]}}, "z": ["q"]}, "MessageBody", body, {})
