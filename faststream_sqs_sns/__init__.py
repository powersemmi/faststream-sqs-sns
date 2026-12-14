"""Amazon SQS broker with SNS fan-out publishing for FastStream.

``CapoSqsBroker`` needs the ``capo`` extra and ``AiobotocoreSqsBroker`` the ``aiobotocore``
extra; both are resolved on first use, so the rest of the package imports with either alone.
"""

from typing import TYPE_CHECKING, Any

from faststream_sqs_sns.annotations import SqsMessage
from faststream_sqs_sns.broker.core import SqsBroker
from faststream_sqs_sns.broker.router import SqsPublisher, SqsRoute, SqsRouter
from faststream_sqs_sns.response import SqsResponse
from faststream_sqs_sns.schemas import FilterPolicy, RedrivePolicy, SnsTopic, SqsQueue
from faststream_sqs_sns.security import AwsSecurity
from faststream_sqs_sns.subscriber.settler import FlowControl

if TYPE_CHECKING:
    from faststream_sqs_sns.broker.aiobotocore import AiobotocoreSqsBroker
    from faststream_sqs_sns.broker.capo import CapoSqsBroker

__all__ = (
    "AiobotocoreSqsBroker",
    "AwsSecurity",
    "CapoSqsBroker",
    "FilterPolicy",
    "FlowControl",
    "RedrivePolicy",
    "SnsTopic",
    "SqsBroker",
    "SqsMessage",
    "SqsPublisher",
    "SqsQueue",
    "SqsResponse",
    "SqsRoute",
    "SqsRouter",
)


def __getattr__(name: str) -> Any:
    # Each broker module imports its backend; a missing extra raises an ImportError naming it.
    if name == "CapoSqsBroker":
        from faststream_sqs_sns.broker.capo import (  # ruff: ignore[import-outside-top-level]
            CapoSqsBroker,
        )

        return CapoSqsBroker
    if name == "AiobotocoreSqsBroker":
        from faststream_sqs_sns.broker.aiobotocore import (  # ruff: ignore[import-outside-top-level]
            AiobotocoreSqsBroker,
        )

        return AiobotocoreSqsBroker
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
