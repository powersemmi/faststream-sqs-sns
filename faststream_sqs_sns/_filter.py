"""The SNS subscription filter policy matcher, run in-process by the test broker.

It follows the AWS documentation of filter policies. A message attribute is read the way SNS
reads it: a `String` is a JSON string, a `Number` a JSON number, a `String.Array` a JSON array,
and a `Binary` is ignored. Both scopes then share one matcher over JSON values, so a string
rule never matches a number and the other way round.

The policy is validated once at setup (`limits.validate_filter_policy`); the matcher trusts it.
"""

import math
from collections.abc import Mapping
from functools import lru_cache
from ipaddress import ip_address, ip_network
from typing import Any, Final, Literal

from faststream._internal._compat import json_loads

__all__ = (
    "RESERVED_OPERATORS",
    "FilterPolicyScope",
    "count_wildcards",
    "matches",
    "or_branches",
)

FilterPolicyScope = Literal["MessageAttributes", "MessageBody"]

# A field name in an `$or` branch that is one of these makes SNS read `$or` as a plain field.
RESERVED_OPERATORS: Final = frozenset({
    "anything-but",
    "cidr",
    "equals-ignore-case",
    "exists",
    "numeric",
    "prefix",
    "suffix",
    "wildcard",
})

_MISSING: Final = object()
_EMPTY: Final[dict[str, Any]] = {}


def or_branches(policy: Mapping[str, Any]) -> list[Mapping[str, Any]] | None:
    """The branches of the `$or` of an object, or None when SNS reads `$or` as a plain field.

    SNS recognises `$or` only for an array of at least two objects none of which has a reserved
    operator as a field name.
    """
    branches = policy.get("$or")
    if not isinstance(branches, list) or len(branches) < 2:
        return None
    for branch in branches:
        if not isinstance(branch, Mapping) or not RESERVED_OPERATORS.isdisjoint(branch):
            return None
    return branches


def matches(
    policy: Mapping[str, Any],
    scope: FilterPolicyScope,
    body: str,
    attributes: Mapping[str, tuple[str | bytes, str]],
) -> bool:
    """Whether SNS would deliver a message with this body and attributes under the policy."""
    if scope == "MessageBody":
        try:
            node = json_loads(body)
        except ValueError:
            return False
        if not isinstance(node, dict):
            return False
        return _object(policy, node, exists_false=True)
    # `"exists": false` never matches a message that has no attributes at all.
    return _object(policy, _attribute_values(attributes), exists_false=bool(attributes))


def _attribute_values(
    attributes: Mapping[str, tuple[str | bytes, str]],
) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for name, (raw, data_type) in attributes.items():
        kind, _, label = data_type.partition(".")
        if kind not in {"String", "Number"}:
            continue  # Binary and unknown types are ignored
        text = raw.decode() if isinstance(raw, bytes) else raw
        value = _attribute_value(kind, label, text)
        if value is not _MISSING:
            values[name] = value
    return values


def _attribute_value(kind: str, label: str, text: str) -> Any:
    try:
        if label == "Array":
            parsed = json_loads(text)
            return parsed if isinstance(parsed, list) else _MISSING
        if kind == "Number":
            number = float(text)
            return number if math.isfinite(number) else _MISSING
    except ValueError:
        return _MISSING
    return text


def _object(
    policy: Mapping[str, Any], node: Mapping[str, Any], *, exists_false: bool
) -> bool:
    branches = or_branches(policy)
    for key, rules in policy.items():
        if branches is not None and key == "$or":
            continue
        if isinstance(rules, Mapping):
            if not _nested(rules, node.get(key), exists_false=exists_false):
                return False
        elif not _leaf(rules, node.get(key, _MISSING), exists_false=exists_false):
            return False
    if branches is None:
        return True
    return any(_object(branch, node, exists_false=exists_false) for branch in branches)


def _nested(policy: Mapping[str, Any], child: Any, *, exists_false: bool) -> bool:
    if isinstance(child, dict):
        return _object(policy, child, exists_false=exists_false)
    if isinstance(child, list):
        # An array of objects matches when one element does; sibling keys stay in one element.
        objects = [item for item in child if isinstance(item, (dict, list))]
        if objects and any(
            _nested(policy, item, exists_false=exists_false) for item in objects
        ):
            return True
    # No object here: the leaves below are all absent.
    return _object(policy, _EMPTY, exists_false=exists_false)


def _leaf(rules: list[Any], value: Any, *, exists_false: bool) -> bool:
    items = _scalars(value)
    for rule in rules:
        if isinstance(rule, dict):
            operator, argument = next(iter(rule.items()))
            if operator == "exists":
                if argument:
                    if any(item is not None for item in items):
                        return True
                elif exists_false and not items:
                    return True
            elif operator == "anything-but":
                if any(_not_excluded(argument, item) for item in items):
                    return True
            elif any(_operator(operator, argument, item) for item in items):
                return True
        elif any(_same(rule, item) for item in items):
            return True
    return False


def _scalars(value: Any) -> list[Any] | tuple[Any, ...]:
    """The scalar values of a field: an array is flattened, an object or a missing field is none."""
    if value is _MISSING or isinstance(value, dict):
        return ()
    if isinstance(value, list):
        flat: list[Any] = []
        for item in value:
            flat.extend(_scalars(item))
        return flat
    return (value,)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _same(rule: Any, value: Any) -> bool:
    """Exact equality that keeps types apart: no string equals a number, no boolean a number."""
    if isinstance(rule, bool) or isinstance(value, bool):
        return isinstance(rule, bool) and isinstance(value, bool) and rule == value
    if _is_number(rule):
        return _is_number(value) and rule == value
    if rule is None:
        return value is None
    return isinstance(rule, str) and isinstance(value, str) and rule == value


def _not_excluded(argument: Any, value: Any) -> bool:
    if isinstance(argument, dict):
        operator, pattern = next(iter(argument.items()))
        return not _operator(operator, pattern, value)
    if isinstance(argument, list):
        return not any(_same(excluded, value) for excluded in argument)
    return not _same(argument, value)


def _operator(operator: str, argument: Any, value: Any) -> bool:
    if operator == "numeric":
        return _is_number(value) and _numeric(argument, value)
    if not isinstance(value, str):
        return False
    if operator == "prefix":
        return value.startswith(argument)
    if operator == "suffix":
        return value.endswith(argument)
    if operator == "equals-ignore-case":
        return bool(value.lower() == argument.lower())
    if operator == "wildcard":
        return _wildcard(argument, value)
    if operator == "cidr":
        return _in_network(argument, value)
    return False


def _numeric(terms: list[Any], value: float) -> bool:
    for index in range(0, len(terms), 2):
        bound = terms[index + 1]
        match terms[index]:
            case "=":
                ok = value == bound
            case "<":
                ok = value < bound
            case "<=":
                ok = value <= bound
            case ">":
                ok = value > bound
            case ">=":
                ok = value >= bound
            case _:
                ok = False
        if not ok:
            return False
    return True


@lru_cache(maxsize=256)
def _wildcard_segments(pattern: str) -> tuple[str, ...]:
    r"""Split a pattern at its unescaped `*`; `\*` is a literal star and `\\` a backslash."""
    segments: list[str] = []
    current: list[str] = []
    chars = iter(pattern)
    for char in chars:
        if char == "\\":
            current.append(next(chars, "\\"))
        elif char == "*":
            segments.append("".join(current))
            current = []
        else:
            current.append(char)
    segments.append("".join(current))
    return tuple(segments)


def count_wildcards(pattern: str) -> int:
    """The number of unescaped `*` in a wildcard pattern."""
    return len(_wildcard_segments(pattern)) - 1


def _wildcard(pattern: str, value: str) -> bool:
    segments = _wildcard_segments(pattern)
    if len(segments) == 1:
        return value == segments[0]
    first, last = segments[0], segments[-1]
    if not value.startswith(first) or not value.endswith(last):
        return False
    position = len(first)
    end = len(value) - len(last)
    if end < position:
        return False
    for middle in segments[1:-1]:
        found = value.find(middle, position, end)
        if found < 0:
            return False
        position = found + len(middle)
    return True


@lru_cache(maxsize=256)
def _network(cidr: str) -> Any:
    return ip_network(cidr, strict=False)


def _in_network(cidr: str, value: str) -> bool:
    try:
        return ip_address(value) in _network(cidr)
    except ValueError:
        return False
