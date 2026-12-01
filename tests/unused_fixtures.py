# Vendored from FastStream (https://github.com/ag2ai/faststream), tests/unused_fixtures.py, Apache-2.0.
# Adapted for faststream-sqs-sns; see tests/NOTICE.
import ast
import inspect
import textwrap
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

import pytest

# Run as `pytest --collect-only -q -m "" -p tests.unused_fixtures`: collection sees the
# live tests without the emulator, so nothing here depends on what a CI job ran.
TESTS_ROOT = Path(__file__).parent


@pytest.hookimpl(trylast=True)
def pytest_collection_finish(session: pytest.Session) -> None:
    problems = [
        *(f"{name} -- never requested" for name in _never_requested(session)),
        *(f"{name} -- requested, never read" for name in _requested_not_read(session)),
    ]

    if problems:
        pytest.exit("Unused fixtures:\n" + "\n".join(problems), returncode=1)


def _never_requested(session: pytest.Session) -> list[str]:
    used = {
        fixturedef
        for item in _tests(session)
        for fixturedefs in item._fixtureinfo.name2fixturedefs.values()
        for fixturedef in fixturedefs
    }

    return sorted(
        f"{fixturedef.argname} @ {_location(fixturedef.func)}"
        for fixturedef in _all_fixture_defs(session)
        if fixturedef not in used
        and TESTS_ROOT in Path(inspect.getfile(fixturedef.func)).parents
    )


def _all_fixture_defs(session: pytest.Session) -> Iterable[Any]:
    # pytest 9.2 replaced the `_arg2fixturedefs` table with `_get_all_fixture_defs()`; both
    # are private, so each is used where it exists
    manager: Any = session._fixturemanager
    if (get_all := getattr(manager, "_get_all_fixture_defs", None)) is not None:
        return list(get_all())
    return [d for defs in manager._arg2fixturedefs.values() for d in defs]


def _requested_not_read(session: pytest.Session) -> list[str]:
    # a fixture wanted for its side effect belongs in `@pytest.mark.usefixtures`
    unread: dict[str, list[str]] = {}

    for item in _tests(session):
        # decorators such as `freeze_time` wrap the test in their own module
        func = inspect.unwrap(item.function)
        if TESTS_ROOT not in Path(inspect.getfile(func)).parents:
            continue

        location = _location(func)
        if location in unread:
            continue

        fixtures = set(item._fixtureinfo.argnames) - {"request"}
        if callspec := getattr(item, "callspec", None):
            fixtures -= set(callspec.params)

        node = ast.parse(textwrap.dedent(inspect.getsource(func))).body[0]
        read = {n.id for n in ast.walk(node) if isinstance(n, ast.Name)}
        unread[location] = sorted(fixtures - read)

    return sorted(
        f"{', '.join(names)} @ {location}" for location, names in unread.items() if names
    )


def _tests(session: pytest.Session) -> list[pytest.Function]:
    return [item for item in session.items if isinstance(item, pytest.Function)]


def _location(func: Callable[..., Any] | None) -> str:
    if func is None:
        return ""
    path = Path(inspect.getfile(func)).relative_to(TESTS_ROOT.parent)
    return f"{path}:{inspect.getsourcelines(func)[1]}"
