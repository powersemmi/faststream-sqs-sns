from typing import TYPE_CHECKING

from typing_extensions import Unpack, override

# Imported first: without the `aiobotocore` extra this raises an ImportError that names it.
from faststream_sqs_sns._transport.aiobotocore import AiobotocoreTransport

from .core import SqsBroker, SqsBrokerOptions

if TYPE_CHECKING:
    from aiobotocore.session import AioSession
    from botocore.config import Config

    from faststream_sqs_sns._transport import ConnectionSettings, Transport

__all__ = ("AiobotocoreSqsBroker",)


class AiobotocoreSqsBroker(SqsBroker):
    """The SQS broker over aiobotocore (extra ``aiobotocore``).

    It takes every argument of ``SqsBroker`` plus aiobotocore's own.

    Args:
        session: an ``AioSession`` for profiles and custom credential resolvers;
            ``aiobotocore.session.get_session()`` when omitted.
        config: a ``botocore.config.Config`` merged over the broker's own (timeouts and pool
            size).
    """

    def __init__(
        self,
        *,
        session: "AioSession | None" = None,
        config: "Config | None" = None,
        **kwargs: Unpack[SqsBrokerOptions],
    ) -> None:
        self._session = session
        self._botocore_config = config
        super().__init__(**kwargs)

    @override
    def _make_transport(self, settings: "ConnectionSettings") -> "Transport":
        return AiobotocoreTransport(
            settings, session=self._session, config=self._botocore_config
        )
