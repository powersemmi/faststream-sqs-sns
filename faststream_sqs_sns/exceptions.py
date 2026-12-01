"""The errors the broker raises, whatever the backend.

Each backend's exceptions are mapped by class into this set, so user code catches the same
classes with capo and with aiobotocore. The backend's exception is kept as ``__cause__``.
"""

from collections.abc import Sequence
from dataclasses import dataclass

__all__ = (
    "BatchFailure",
    "BatchPublishError",
    "InvalidReceiptError",
    "QueueNotFoundError",
    "ServiceUnavailableError",
    "SqsError",
    "SqsServiceError",
    "ThrottledError",
    "TopicNotFoundError",
)


class SqsError(Exception):
    """The base of every SQS and SNS error the broker raises.

    Attributes:
        retryable: whether the same call may succeed when repeated later.
    """

    retryable: bool = False

    def __init__(self, message: str = "", *, retryable: bool | None = None) -> None:
        super().__init__(message)
        if retryable is not None:
            self.retryable = retryable


class QueueNotFoundError(SqsError):
    """The queue does not exist, or the caller may not see it."""


class TopicNotFoundError(SqsError):
    """The topic does not exist, or the caller may not see it."""


class ThrottledError(SqsError):
    """The service throttled the call (request rate or KMS)."""

    retryable = True


class InvalidReceiptError(SqsError):
    """A receipt handle is invalid or its message is no longer in flight."""


class ServiceUnavailableError(SqsError):
    """The service could not be reached: a connection failure or a timeout."""

    retryable = True


class SqsServiceError(SqsError):
    """Any other error the service answered with.

    Attributes:
        code: the service's error code, such as ``"AccessDenied"`` or ``"QueueNameExists"``.
    """

    def __init__(self, message: str = "", *, code: str, retryable: bool = False) -> None:
        super().__init__(message, retryable=retryable)
        self.code = code


@dataclass(frozen=True, slots=True)
class BatchFailure:
    """One entry a batch call did not take.

    Attributes:
        id: the entry id; for ``publish_batch`` the index of the message in the call.
        code: the service's error code for the entry.
        message: the service's text for the entry.
    """

    id: str
    code: str
    message: str


class BatchPublishError(SqsError):
    """Some messages of a ``publish_batch`` were not sent.

    Attributes:
        message_ids: the id of each sent message and ``None`` for each failed one, in the order
            of the call.
        failures: the entries the service refused.
    """

    def __init__(
        self,
        message_ids: Sequence[str | None],
        failures: Sequence[BatchFailure],
    ) -> None:
        detail = ", ".join(f"#{f.id} {f.code}" for f in failures)
        super().__init__(
            f"{len(failures)} of {len(message_ids)} messages failed: {detail}"
        )
        self.message_ids = list(message_ids)
        self.failures = list(failures)
