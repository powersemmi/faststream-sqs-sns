from typing import Any

from typing_extensions import Unpack

# Imported first: without the `capo` extra this raises an ImportError that names it.
from faststream_sqs_sns.broker.capo import CapoSqsBroker

from .fastapi import SqsRouterBase, SqsRouterOptions

__all__ = ("CapoSqsRouter",)


class CapoSqsRouter(SqsRouterBase):
    """FastAPI router over ``CapoSqsBroker`` (extra ``capo``).

    Takes the arguments of ``CapoSqsBroker`` and of ``fastapi.APIRouter``: the broker's
    ``dependencies`` are the FastAPI ``dependencies`` here and its ``tags`` are
    ``specification_tags``.

    Args:
        credentials_provider: a capo ``CredentialsProvider`` given to both clients.
        retry_mode: capo's retry mode for both clients.
        retry_max_attempts: capo's attempts per call for both clients.
    """

    broker_class = CapoSqsBroker
    broker: CapoSqsBroker

    def __init__(
        self,
        *,
        credentials_provider: Any = None,
        retry_mode: str | None = None,
        retry_max_attempts: int | None = None,
        **kwargs: Unpack[SqsRouterOptions],
    ) -> None:
        super().__init__(
            backend_options={
                "credentials_provider": credentials_provider,
                "retry_mode": retry_mode,
                "retry_max_attempts": retry_max_attempts,
            },
            **kwargs,
        )
