"""The package with one backend extra installed: run alone in CI for each extra."""

import importlib
import importlib.util

import pytest

EXTRAS = {
    # broker name: (the module the extra installs, the extra)
    "CapoSqsBroker": ("capo_sqs", "capo"),
    "AiobotocoreSqsBroker": ("aiobotocore", "aiobotocore"),
}
ROUTERS = {
    "CapoSqsBroker": "CapoSqsRouter",
    "AiobotocoreSqsBroker": "AiobotocoreSqsRouter",
}


def installed(module: str) -> bool:
    return importlib.util.find_spec(module) is not None


def test_the_core_imports_with_any_extra() -> None:
    from faststream_sqs_sns import (  # ruff: ignore[import-outside-top-level]
        SnsTopic,
        SqsQueue,
        SqsRouter,
    )
    from faststream_sqs_sns.testing import (  # ruff: ignore[import-outside-top-level]
        TestSqsBroker,
    )

    assert SqsQueue("q").queue_name == "q"
    assert SnsTopic("t").topic_name == "t"
    assert SqsRouter(prefix="p").config.prefix == "p"
    assert TestSqsBroker.__name__ == "TestSqsBroker"


@pytest.mark.parametrize("name", sorted(EXTRAS))
def test_present_broker_imports(name: str) -> None:
    module, _ = EXTRAS[name]
    if not installed(module):
        pytest.skip(f"{module} is not installed")
    package = importlib.import_module("faststream_sqs_sns")
    broker = getattr(package, name)(region="us-east-1")
    assert type(broker).__name__ == name


@pytest.mark.parametrize("name", sorted(EXTRAS))
def test_missing_extra_is_named(name: str) -> None:
    module, extra = EXTRAS[name]
    if installed(module):
        pytest.skip(f"{module} is installed")
    package = importlib.import_module("faststream_sqs_sns")
    with pytest.raises(
        ImportError, match=f'pip install "faststream-sqs-sns\\[{extra}\\]"'
    ):
        getattr(package, name)


@pytest.mark.parametrize("name", sorted(EXTRAS))
def test_missing_extra_is_named_by_the_fastapi_router(name: str) -> None:
    module, extra = EXTRAS[name]
    if installed(module) or not installed("fastapi"):
        pytest.skip(f"{module} is installed or fastapi is not")
    fastapi = importlib.import_module("faststream_sqs_sns.fastapi")
    with pytest.raises(ImportError, match=f"\\[{extra}\\]"):
        getattr(fastapi, ROUTERS[name])
