"""SNS filter policy cases shared by the unit tests and the live LocalStack test.

Each case says whether SNS delivers a message to a subscription with the policy. The expected
result follows the AWS documentation; a case LocalStack answers differently is marked
`live=False` with the reason.
"""

import json
from dataclasses import dataclass
from typing import Any, Literal

__all__ = ("CASES", "FilterCase")


@dataclass(frozen=True)
class FilterCase:
    id: str
    policy: dict[str, Any]
    scope: Literal["MessageAttributes", "MessageBody"]
    body: str
    attributes: dict[str, tuple[str, str]]
    delivered: bool
    live: bool = True


def _attrs(
    case_id: str,
    policy: dict[str, Any],
    attributes: dict[str, tuple[str, str]],
    delivered: bool,
    *,
    live: bool = True,
) -> FilterCase:
    return FilterCase(
        f"attr-{case_id}",
        policy,
        "MessageAttributes",
        "payload",
        attributes,
        delivered,
        live,
    )


def _body(
    case_id: str,
    policy: dict[str, Any],
    payload: Any,
    delivered: bool,
    *,
    live: bool = True,
) -> FilterCase:
    text = payload if isinstance(payload, str) else json.dumps(payload)
    return FilterCase(f"body-{case_id}", policy, "MessageBody", text, {}, delivered, live)


def _s(value: str) -> tuple[str, str]:
    return value, "String"


def _n(value: str) -> tuple[str, str]:
    return value, "Number"


def _arr(*values: Any) -> tuple[str, str]:
    return json.dumps(list(values)), "String.Array"


_LS_NO_BINARY = "LocalStack reads a Binary attribute as present; SNS ignores Binary"
_LS_NO_NUMBER_ARRAY = "LocalStack does not know the Number.Array type"
_LS_NO_WILDCARD = "LocalStack refuses the wildcard operator"
_LS_NO_ANYBUT_SUFFIX = "LocalStack refuses anything-but with suffix or wildcard"
_LS_TYPES = "LocalStack compares a policy value to the attribute text without its type"
_LS_EMPTY_ATTRS = "LocalStack lets exists:false match a message without attributes"

CASES: tuple[FilterCase, ...] = (
    # exact string, attributes
    _attrs("string-exact-hit", {"k": ["a"]}, {"k": _s("a")}, True),
    _attrs("string-exact-miss", {"k": ["a"]}, {"k": _s("b")}, False),
    _attrs("string-case-sensitive", {"k": ["a"]}, {"k": _s("A")}, False),
    _attrs("string-or-values", {"k": ["a", "b"]}, {"k": _s("b")}, True),
    _attrs("string-missing-attribute", {"k": ["a"]}, {"other": _s("a")}, False),
    _attrs("string-no-attributes", {"k": ["a"]}, {}, False),
    _attrs("and-keys-both", {"k": ["a"], "j": ["b"]}, {"k": _s("a"), "j": _s("b")}, True),
    _attrs("and-keys-one-missing", {"k": ["a"], "j": ["b"]}, {"k": _s("a")}, False),
    _attrs(
        "and-keys-one-wrong",
        {"k": ["a"], "j": ["b"]},
        {"k": _s("a"), "j": _s("c")},
        False,
    ),
    _attrs("extra-attribute-ignored", {"k": ["a"]}, {"k": _s("a"), "x": _s("y")}, True),
    # exact number, attributes
    _attrs("number-exact-miss", {"k": [100]}, {"k": _n("101")}, False),
    # string array
    _attrs("array-element-hit", {"k": ["a"]}, {"k": _arr("b", "a")}, True),
    _attrs("array-element-miss", {"k": ["a"]}, {"k": _arr("b", "c")}, False),
    _attrs("array-empty", {"k": ["a"]}, {"k": _arr()}, False),
    _attrs("array-number-elements", {"k": [1]}, {"k": _arr(1, 2)}, True),
    _attrs("array-boolean-element", {"k": [True]}, {"k": _arr(True)}, True),
    _attrs("array-string-elements-vs-number-rule", {"k": [1]}, {"k": _arr("1")}, False),
    _attrs(
        "array-prefix", {"k": [{"prefix": "ba"}]}, {"k": _arr("rugby", "baseball")}, True
    ),
    _attrs("array-numeric", {"k": [{"numeric": [">", 5]}]}, {"k": _arr(1, 9)}, True),
    _attrs(
        "array-numeric-miss", {"k": [{"numeric": [">", 5]}]}, {"k": _arr(1, 2)}, False
    ),
    _attrs(
        "array-custom-type-array",
        {"k": [1]},
        {"k": ("[1, 2]", "Number.Array")},
        True,
        live=False,
    ),
    # custom data types and binary
    _attrs("custom-string-type", {"k": ["a"]}, {"k": ("a", "String.custom")}, True),
    _attrs(
        "custom-number-type",
        {"k": [{"numeric": ["=", 5]}]},
        {"k": ("5", "Number.custom")},
        True,
    ),
    _attrs("binary-ignored", {"k": ["a"]}, {"k": ("a", "Binary")}, False, live=False),
    _attrs(
        "binary-not-existing",
        {"k": [{"exists": True}]},
        {"k": ("a", "Binary")},
        False,
        live=False,
    ),
    # prefix, suffix, equals-ignore-case
    _attrs("prefix-hit", {"k": [{"prefix": "bas"}]}, {"k": _s("baseball")}, True),
    _attrs("prefix-miss", {"k": [{"prefix": "bas"}]}, {"k": _s("rugby")}, False),
    _attrs(
        "prefix-case-sensitive", {"k": [{"prefix": "bas"}]}, {"k": _s("Baseball")}, False
    ),
    _attrs("prefix-whole-value", {"k": [{"prefix": "abc"}]}, {"k": _s("abc")}, True),
    _attrs(
        "prefix-longer-than-value", {"k": [{"prefix": "abcd"}]}, {"k": _s("abc")}, False
    ),
    _attrs(
        "prefix-or-exact", {"k": ["x", {"prefix": "ba"}]}, {"k": _s("baseball")}, True
    ),
    _attrs("suffix-hit", {"k": [{"suffix": "ball"}]}, {"k": _s("baseball")}, True),
    _attrs("suffix-miss", {"k": [{"suffix": "ball"}]}, {"k": _s("rugby")}, False),
    _attrs(
        "ignore-case-hit",
        {"k": [{"equals-ignore-case": "tennis"}]},
        {"k": _s("TeNnis")},
        True,
    ),
    _attrs(
        "ignore-case-miss",
        {"k": [{"equals-ignore-case": "tennis"}]},
        {"k": _s("tennis!")},
        False,
    ),
    # wildcard
    _attrs(
        "wildcard-suffix-form",
        {"k": [{"wildcard": "*ball"}]},
        {"k": _s("baseball")},
        True,
        live=False,
    ),
    _attrs(
        "wildcard-miss",
        {"k": [{"wildcard": "*ball"}]},
        {"k": _s("rugby")},
        False,
        live=False,
    ),
    _attrs(
        "wildcard-middle",
        {"k": [{"wildcard": "a*c*e"}]},
        {"k": _s("abcde")},
        True,
        live=False,
    ),
    _attrs(
        "wildcard-middle-order",
        {"k": [{"wildcard": "a*c*b"}]},
        {"k": _s("abcde")},
        False,
        live=False,
    ),
    _attrs(
        "wildcard-matches-empty-run",
        {"k": [{"wildcard": "ab*"}]},
        {"k": _s("ab")},
        True,
        live=False,
    ),
    _attrs(
        "wildcard-overlap-not-reused",
        {"k": [{"wildcard": "ab*ba"}]},
        {"k": _s("aba")},
        False,
        live=False,
    ),
    _attrs(
        "wildcard-escaped-star",
        {"k": [{"wildcard": "a\\*b"}]},
        {"k": _s("a*b")},
        True,
        live=False,
    ),
    _attrs(
        "wildcard-escaped-star-no-glob",
        {"k": [{"wildcard": "a\\*b"}]},
        {"k": _s("axb")},
        False,
        live=False,
    ),
    # anything-but
    _attrs(
        "anything-but-single-hit", {"k": [{"anything-but": "a"}]}, {"k": _s("b")}, True
    ),
    _attrs(
        "anything-but-single-excluded",
        {"k": [{"anything-but": "a"}]},
        {"k": _s("a")},
        False,
    ),
    _attrs(
        "anything-but-list-hit",
        {"k": [{"anything-but": ["a", "b"]}]},
        {"k": _s("c")},
        True,
    ),
    _attrs(
        "anything-but-list-excluded",
        {"k": [{"anything-but": ["a", "b"]}]},
        {"k": _s("b")},
        False,
    ),
    _attrs(
        "anything-but-missing", {"k": [{"anything-but": ["a"]}]}, {"x": _s("b")}, False
    ),
    _attrs(
        "anything-but-array-mixed",
        {"k": [{"anything-but": ["rugby", "tennis"]}]},
        {"k": _arr("rugby", "baseball")},
        True,
    ),
    _attrs(
        "anything-but-array-all-excluded",
        {"k": [{"anything-but": ["rugby", "tennis"]}]},
        {"k": _arr("rugby")},
        False,
    ),
    _attrs(
        "anything-but-number-hit",
        {"k": [{"anything-but": [100, 500]}]},
        {"k": _n("101")},
        True,
        live=False,
    ),
    _attrs(
        "anything-but-number-excluded",
        {"k": [{"anything-but": [100, 500]}]},
        {"k": _n("100")},
        False,
        live=False,
    ),
    _attrs(
        "anything-but-number-array",
        {"k": [{"anything-but": [100, 500]}]},
        {"k": ("[100, 50]", "Number.Array")},
        True,
        live=False,
    ),
    _attrs(
        "anything-but-prefix-hit",
        {"k": [{"anything-but": {"prefix": "order-"}}]},
        {"k": _s("data-entry")},
        True,
    ),
    _attrs(
        "anything-but-prefix-excluded",
        {"k": [{"anything-but": {"prefix": "order-"}}]},
        {"k": _s("order-cancelled")},
        False,
    ),
    _attrs(
        "anything-but-suffix-hit",
        {"k": [{"anything-but": {"suffix": "ball"}}]},
        {"k": _s("hockey")},
        True,
        live=False,
    ),
    _attrs(
        "anything-but-suffix-excluded",
        {"k": [{"anything-but": {"suffix": "ball"}}]},
        {"k": _s("baseball")},
        False,
        live=False,
    ),
    _attrs(
        "anything-but-wildcard-excluded",
        {"k": [{"anything-but": {"wildcard": "*ball"}}]},
        {"k": _arr("baseball", "basketball")},
        False,
        live=False,
    ),
    _attrs(
        "anything-but-wildcard-hit",
        {"k": [{"anything-but": {"wildcard": "*ball"}}]},
        {"k": _arr("hockey", "rugby")},
        True,
        live=False,
    ),
    _attrs(
        "anything-but-with-exists-false-absent",
        {"k": [{"anything-but": ["a"]}, {"exists": False}], "o": ["x"]},
        {"o": _s("x")},
        True,
    ),
    # numeric
    _attrs(
        "numeric-eq-hit", {"k": [{"numeric": ["=", 301.5]}]}, {"k": _n("301.5")}, True
    ),
    _attrs(
        "numeric-eq-exponent",
        {"k": [{"numeric": ["=", 301.5]}]},
        {"k": _n("3.015e2")},
        True,
    ),
    _attrs(
        "numeric-eq-miss", {"k": [{"numeric": ["=", 301.5]}]}, {"k": _n("301")}, False
    ),
    _attrs("numeric-gt-hit", {"k": [{"numeric": [">", 100]}]}, {"k": _n("100.5")}, True),
    _attrs(
        "numeric-gt-boundary", {"k": [{"numeric": [">", 100]}]}, {"k": _n("100")}, False
    ),
    _attrs(
        "numeric-ge-boundary", {"k": [{"numeric": [">=", 100]}]}, {"k": _n("100")}, True
    ),
    _attrs("numeric-lt-negative", {"k": [{"numeric": ["<", 0]}]}, {"k": _n("-3")}, True),
    _attrs("numeric-lt-boundary", {"k": [{"numeric": ["<", 0]}]}, {"k": _n("0")}, False),
    _attrs("numeric-le-boundary", {"k": [{"numeric": ["<=", 0]}]}, {"k": _n("0")}, True),
    _attrs(
        "numeric-range-inside",
        {"k": [{"numeric": [">", 0, "<=", 150]}]},
        {"k": _n("150")},
        True,
    ),
    _attrs(
        "numeric-range-low-edge",
        {"k": [{"numeric": [">", 0, "<=", 150]}]},
        {"k": _n("0")},
        False,
    ),
    _attrs(
        "numeric-range-above",
        {"k": [{"numeric": [">", 0, "<=", 150]}]},
        {"k": _n("151")},
        False,
    ),
    _attrs(
        "numeric-range-ge-lt",
        {"k": [{"numeric": [">=", 1, "<", 3]}]},
        {"k": _n("1")},
        True,
    ),
    _attrs(
        "numeric-range-ge-lt-top",
        {"k": [{"numeric": [">=", 1, "<", 3]}]},
        {"k": _n("3")},
        False,
    ),
    _attrs(
        "numeric-on-string-attribute",
        {"k": [{"numeric": [">", 1]}]},
        {"k": _s("5")},
        False,
        live=False,
    ),
    _attrs(
        "numeric-on-non-numeric-text",
        {"k": [{"numeric": [">", 1]}]},
        {"k": _s("abc")},
        False,
    ),
    _attrs(
        "numeric-five-decimals",
        {"k": [{"numeric": ["=", 0.00001]}]},
        {"k": _n("0.00001")},
        True,
    ),
    # cidr
    _attrs("cidr-hit", {"k": [{"cidr": "10.0.0.0/24"}]}, {"k": _s("10.0.0.255")}, True),
    _attrs("cidr-miss", {"k": [{"cidr": "10.0.0.0/24"}]}, {"k": _s("10.1.1.0")}, False),
    _attrs(
        "cidr-not-an-address", {"k": [{"cidr": "10.0.0.0/24"}]}, {"k": _s("host")}, False
    ),
    _attrs(
        "cidr-ipv6", {"k": [{"cidr": "2001:db8::/32"}]}, {"k": _s("2001:db8::1")}, True
    ),
    _attrs(
        "cidr-family-mismatch",
        {"k": [{"cidr": "10.0.0.0/8"}]},
        {"k": _s("2001:db8::1")},
        False,
    ),
    # exists
    _attrs("exists-true-present", {"k": [{"exists": True}]}, {"k": _s("a")}, True),
    _attrs("exists-true-absent", {"k": [{"exists": True}]}, {"j": _s("a")}, False),
    _attrs("exists-true-no-attributes", {"k": [{"exists": True}]}, {}, False),
    _attrs("exists-true-number", {"k": [{"exists": True}]}, {"k": _n("1")}, True),
    _attrs("exists-true-array", {"k": [{"exists": True}]}, {"k": _arr("a")}, True),
    _attrs("exists-false-absent", {"k": [{"exists": False}]}, {"j": _s("a")}, True),
    _attrs("exists-false-present", {"k": [{"exists": False}]}, {"k": _s("a")}, False),
    _attrs(
        "exists-false-no-attributes", {"k": [{"exists": False}]}, {}, False, live=False
    ),
    _attrs(
        "exists-false-and-value",
        {"k": [{"exists": False}], "j": ["x"]},
        {"j": _s("x")},
        True,
    ),
    # or operator, attributes
    _attrs(
        "or-first-branch", {"$or": [{"a": ["1"]}, {"b": ["2"]}]}, {"a": _s("1")}, True
    ),
    _attrs(
        "or-second-branch", {"$or": [{"a": ["1"]}, {"b": ["2"]}]}, {"b": _s("2")}, True
    ),
    _attrs(
        "or-no-branch",
        {"$or": [{"a": ["1"]}, {"b": ["2"]}]},
        {"a": _s("9"), "b": _s("9")},
        False,
    ),
    _attrs(
        "or-with-and-key-met",
        {"s": ["x"], "$or": [{"a": ["1"]}, {"b": ["2"]}]},
        {"s": _s("x"), "b": _s("2")},
        True,
    ),
    _attrs(
        "or-with-and-key-missing",
        {"s": ["x"], "$or": [{"a": ["1"]}, {"b": ["2"]}]},
        {"b": _s("2")},
        False,
    ),
    _attrs(
        "or-branch-with-and",
        {"$or": [{"a": ["1"], "c": ["3"]}, {"b": ["2"]}]},
        {"a": _s("1")},
        False,
    ),
    _attrs(
        "or-nested-or",
        {
            "s": ["x"],
            "$or": [{"a": ["1"]}, {"m": ["t"], "$or": [{"c": ["3"]}, {"d": ["4"]}]}],
        },
        {"s": _s("x"), "m": _s("t"), "d": _s("4")},
        True,
    ),
    _attrs(
        "or-nested-or-inner-fails",
        {
            "s": ["x"],
            "$or": [{"a": ["1"]}, {"m": ["t"], "$or": [{"c": ["3"]}, {"d": ["4"]}]}],
        },
        {"s": _s("x"), "m": _s("t")},
        False,
    ),
    _attrs(
        "or-single-object-is-plain-field",
        {"$or": [{"a": ["1"]}]},
        {"a": _s("1")},
        False,
        live=False,
    ),
    # body scope: exact values and types
    _body("string-hit", {"k": ["a"]}, {"k": "a"}, True),
    _body("string-miss", {"k": ["a"]}, {"k": "b"}, False),
    _body("string-or", {"k": ["a", "b"]}, {"k": "b"}, True),
    _body("missing-key", {"k": ["a"]}, {"j": "a"}, False),
    _body("and-keys", {"k": ["a"], "j": ["b"]}, {"k": "a", "j": "b"}, True),
    _body("and-keys-one-wrong", {"k": ["a"], "j": ["b"]}, {"k": "a", "j": "c"}, False),
    _body("number-hit", {"k": [100]}, {"k": 100}, True),
    _body("number-float-hit", {"k": [301.5]}, {"k": 3.015e2}, True),
    _body("number-vs-string-rule", {"k": ["100"]}, {"k": 100}, False),
    _body("string-vs-number-rule", {"k": [100]}, {"k": "100"}, False),
    _body("true-hit", {"k": [True]}, {"k": True}, True),
    _body("false-hit", {"k": [False]}, {"k": False}, True),
    _body("true-vs-string", {"k": [True]}, {"k": "true"}, False),
    _body("true-vs-one", {"k": [True]}, {"k": 1}, False, live=False),
    _body("null-hit", {"k": [None]}, {"k": None}, True),
    _body("null-vs-absent", {"k": [None]}, {"j": 1}, False),
    _body("null-vs-string", {"k": [None]}, {"k": "null"}, False),
    # body scope: arrays and nesting
    _body("array-element-hit", {"k": ["a"]}, {"k": ["b", "a"]}, True),
    _body("array-element-miss", {"k": ["a"]}, {"k": ["b", "c"]}, False),
    _body("array-empty", {"k": ["a"]}, {"k": []}, False),
    _body("array-numbers", {"k": [{"numeric": [">", 5]}]}, {"k": [1, 9]}, True),
    _body("nested-hit", {"a": {"b": ["x"]}}, {"a": {"b": "x"}}, True),
    _body("nested-miss", {"a": {"b": ["x"]}}, {"a": {"b": "y"}}, False),
    _body("nested-parent-missing", {"a": {"b": ["x"]}}, {"c": "x"}, False),
    _body("nested-parent-scalar", {"a": {"b": ["x"]}}, {"a": "x"}, False),
    _body("nested-deep", {"a": {"b": {"c": [1]}}}, {"a": {"b": {"c": 1}}}, True),
    _body(
        "nested-two-leaves",
        {"a": {"b": ["x"], "c": ["y"]}},
        {"a": {"b": "x", "c": "y"}},
        True,
    ),
    _body(
        "nested-two-leaves-one-wrong",
        {"a": {"b": ["x"], "c": ["y"]}},
        {"a": {"b": "x", "c": "z"}},
        False,
    ),
    _body(
        "nested-array-of-objects",
        {"a": {"b": ["x"]}},
        {"a": [{"b": "w"}, {"b": "x"}]},
        True,
    ),
    _body(
        "nested-array-siblings-same-element",
        {"a": {"b": ["x"], "c": ["y"]}},
        {"a": [{"b": "x", "c": "z"}, {"b": "w", "c": "y"}]},
        False,
        live=False,
    ),
    _body(
        "nested-array-siblings-one-element",
        {"a": {"b": ["x"], "c": ["y"]}},
        {"a": [{"b": "w", "c": "z"}, {"b": "x", "c": "y"}]},
        True,
    ),
    _body(
        "nested-mixed-with-top",
        {"s": ["t"], "a": {"b": [1]}},
        {"s": "t", "a": {"b": 1}},
        True,
    ),
    _body("extra-fields-ignored", {"k": ["a"]}, {"k": "a", "x": {"y": [1, 2]}}, True),
    # body scope: operators
    _body("prefix", {"k": [{"prefix": "bas"}]}, {"k": "baseball"}, True),
    _body("prefix-miss", {"k": [{"prefix": "bas"}]}, {"k": "rugby"}, False),
    _body("prefix-on-number", {"k": [{"prefix": "1"}]}, {"k": 100}, False, live=False),
    _body("suffix", {"k": [{"suffix": "ball"}]}, {"k": "baseball"}, True),
    _body(
        "ignore-case", {"k": [{"equals-ignore-case": "tennis"}]}, {"k": "TENNIS"}, True
    ),
    _body(
        "wildcard", {"k": [{"wildcard": "*ball"}]}, {"k": "basketball"}, True, live=False
    ),
    _body("anything-but-hit", {"k": [{"anything-but": ["a", "b"]}]}, {"k": "c"}, True),
    _body(
        "anything-but-excluded", {"k": [{"anything-but": ["a", "b"]}]}, {"k": "a"}, False
    ),
    _body(
        "anything-but-array-mixed",
        {"k": [{"anything-but": ["rugby", "tennis"]}]},
        {"k": ["rugby", "baseball"]},
        True,
    ),
    _body(
        "anything-but-array-excluded",
        {"k": [{"anything-but": ["rugby", "tennis"]}]},
        {"k": ["rugby"]},
        False,
    ),
    _body(
        "anything-but-number-excluded",
        {"k": [{"anything-but": [100, 500]}]},
        {"k": 100},
        False,
    ),
    _body(
        "anything-but-number-array",
        {"k": [{"anything-but": [100, 500]}]},
        {"k": [100, 50]},
        True,
    ),
    _body(
        "anything-but-prefix",
        {"k": [{"anything-but": {"prefix": "order-"}}]},
        {"k": "order-1"},
        False,
    ),
    _body(
        "anything-but-prefix-hit",
        {"k": [{"anything-but": {"prefix": "order-"}}]},
        {"k": "data"},
        True,
    ),
    _body(
        "anything-but-suffix",
        {"k": [{"anything-but": {"suffix": "ball"}}]},
        {"k": "baseball"},
        False,
        live=False,
    ),
    _body("numeric-range", {"k": [{"numeric": [">", 0, "<=", 150]}]}, {"k": 150}, True),
    _body(
        "numeric-range-miss", {"k": [{"numeric": [">", 0, "<=", 150]}]}, {"k": 151}, False
    ),
    _body(
        "numeric-on-string", {"k": [{"numeric": [">", 0]}]}, {"k": "5"}, False, live=False
    ),
    _body("numeric-exponent", {"k": [{"numeric": ["=", 301.5]}]}, '{"k": 3.015e2}', True),
    _body("cidr", {"k": [{"cidr": "10.0.0.0/24"}]}, {"k": "10.0.0.7"}, True),
    _body("cidr-miss", {"k": [{"cidr": "10.0.0.0/24"}]}, {"k": "10.1.1.0"}, False),
    _body("exists-true", {"k": [{"exists": True}]}, {"k": "a"}, True),
    _body("exists-true-absent", {"k": [{"exists": True}]}, {"j": "a"}, False),
    _body("exists-true-array", {"k": [{"exists": True}]}, {"k": ["a"]}, True),
    _body("exists-false-absent", {"k": [{"exists": False}]}, {"j": "a"}, True),
    _body("exists-false-present", {"k": [{"exists": False}]}, {"k": "a"}, False),
    _body("exists-false-empty-object", {"k": [{"exists": False}]}, {}, True),
    _body("exists-nested-true", {"a": {"b": [{"exists": True}]}}, {"a": {"b": 1}}, True),
    _body(
        "exists-nested-false-parent-missing",
        {"a": {"b": [{"exists": False}]}},
        {"c": 1},
        True,
    ),
    _body(
        "exists-nested-false-present",
        {"a": {"b": [{"exists": False}]}},
        {"a": {"b": 1}},
        False,
    ),
    # body scope: or
    _body("or-first", {"$or": [{"a": ["1"]}, {"b": ["2"]}]}, {"a": "1"}, True),
    _body("or-second", {"$or": [{"a": ["1"]}, {"b": ["2"]}]}, {"b": "2"}, True),
    _body("or-none", {"$or": [{"a": ["1"]}, {"b": ["2"]}]}, {"a": "9"}, False),
    _body(
        "or-with-and",
        {"s": ["x"], "$or": [{"a": ["1"]}, {"b": ["2"]}]},
        {"s": "x", "b": "2"},
        True,
    ),
    _body(
        "or-with-and-missing",
        {"s": ["x"], "$or": [{"a": ["1"]}, {"b": ["2"]}]},
        {"b": "2"},
        False,
    ),
    _body(
        "or-nested-policy",
        {"d": {"s": ["x"], "$or": [{"a": ["1"]}, {"b": ["2"]}]}},
        {"d": {"s": "x", "b": "2"}},
        True,
    ),
    _body(
        "or-nested-policy-miss",
        {"d": {"s": ["x"], "$or": [{"a": ["1"]}, {"b": ["2"]}]}},
        {"d": {"s": "x"}},
        False,
    ),
    # body scope: the body itself
    _body("not-json", {"k": ["a"]}, "plain text", False),
    _body("json-array", {"k": ["a"]}, "[1, 2]", False),
    _body("json-string", {"k": ["a"]}, '"a"', False),
    _body("json-number", {"k": [1]}, "1", False),
    _body("exists-false-on-non-json", {"k": [{"exists": False}]}, "plain text", False),
    # scope separation
    FilterCase(
        "scope-attributes-ignores-body",
        {"k": ["a"]},
        "MessageAttributes",
        '{"k": "a"}',
        {},
        False,
    ),
    FilterCase(
        "scope-body-ignores-attributes",
        {"k": ["a"]},
        "MessageBody",
        '{"j": 1}',
        {"k": _s("a")},
        False,
    ),
)
