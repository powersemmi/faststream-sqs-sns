"""FastAPI integration; importing it requires ``fastapi``.

``CapoSqsRouter`` needs the ``capo`` extra and ``AiobotocoreSqsRouter`` the ``aiobotocore``
extra. Each is resolved on first access, so ``from faststream_sqs_sns.fastapi import
CapoSqsRouter`` works with only ``capo`` installed and a missing extra raises its own
ImportError.
"""

from typing import TYPE_CHECKING, Annotated, Any

from faststream._internal.fastapi.context import Context, ContextRepo, Logger

from faststream_sqs_sns.broker.core import SqsBroker as SB
from faststream_sqs_sns.message import SqsMessage as SM

if TYPE_CHECKING:
    from .aiobotocore import AiobotocoreSqsRouter
    from .capo import CapoSqsRouter

__all__ = (
    "AiobotocoreSqsRouter",
    "CapoSqsRouter",
    "Context",
    "ContextRepo",
    "Logger",
    "SqsBroker",
    "SqsMessage",
)

SqsMessage = Annotated[SM, Context("message")]
SqsBroker = Annotated[SB, Context("broker")]


def __getattr__(name: str) -> Any:
    # Each router module imports its backend; a missing extra raises an ImportError naming it.
    if name == "CapoSqsRouter":
        from .capo import CapoSqsRouter  # ruff: ignore[import-outside-top-level]

        return CapoSqsRouter
    if name == "AiobotocoreSqsRouter":
        from .aiobotocore import (  # ruff: ignore[import-outside-top-level]
            AiobotocoreSqsRouter,
        )

        return AiobotocoreSqsRouter
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
