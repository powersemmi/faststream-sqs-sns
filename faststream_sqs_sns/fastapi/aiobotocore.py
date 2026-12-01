from typing import TYPE_CHECKING

from typing_extensions import Unpack

# Imported first: without the `aiobotocore` extra this raises an ImportError that names it.
from faststream_sqs_sns.broker.aiobotocore import AiobotocoreSqsBroker

from .fastapi import SqsRouterBase, SqsRouterOptions

if TYPE_CHECKING:
    from aiobotocore.session import AioSession
    from botocore.config import Config

__all__ = ("AiobotocoreSqsRouter",)


class AiobotocoreSqsRouter(SqsRouterBase):
    """FastAPI router over ``AiobotocoreSqsBroker`` (extra ``aiobotocore``).

    Takes the arguments of ``AiobotocoreSqsBroker`` and of ``fastapi.APIRouter``: the
    broker's ``dependencies`` are the FastAPI ``dependencies`` here and its ``tags`` are
    ``specification_tags``.

    Args:
        session: an ``AioSession`` for profiles and custom credential resolvers.
        config: a ``botocore.config.Config`` merged over the broker's own.
    """

    broker_class = AiobotocoreSqsBroker
    broker: AiobotocoreSqsBroker

    def __init__(
        self,
        *,
        session: "AioSession | None" = None,
        config: "Config | None" = None,
        **kwargs: Unpack[SqsRouterOptions],
    ) -> None:
        super().__init__(
            backend_options={"session": session, "config": config},
            **kwargs,
        )
