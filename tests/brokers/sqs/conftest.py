from collections.abc import Iterator

import pytest

from .basic import BACKENDS, use_backend


def pytest_generate_tests(metafunc: pytest.Metafunc) -> None:
    # A live test runs once per backend; an in-process one once.
    definition = metafunc.definition
    live = definition.get_closest_marker("aws") or definition.get_closest_marker(
        "connected"
    )
    if live and "backend" in metafunc.fixturenames:
        metafunc.parametrize("backend", BACKENDS, indirect=True)


# Every test of this package builds its brokers through the backend in force.
@pytest.fixture(autouse=True)  # ruff: ignore[pytest-fixture-autouse]
def backend(request: pytest.FixtureRequest) -> Iterator[str]:
    name: str = getattr(request, "param", "capo")
    with use_backend(name):
        yield name


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    # A shared testcase marked `connected` needs a real service: here, LocalStack.
    for item in items:
        if item.get_closest_marker("connected") and not item.get_closest_marker("aws"):
            item.add_marker(pytest.mark.aws)
