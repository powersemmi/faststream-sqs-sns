from typing import TYPE_CHECKING, Any

from typing_extensions import Unpack, override

# Imported first: without the `capo` extra this raises an ImportError that names it.
from faststream_sqs_sns._transport.capo import CapoTransport

from .core import SqsBroker, SqsBrokerOptions

if TYPE_CHECKING:
    from faststream_sqs_sns._transport import ConnectionSettings, Transport

__all__ = ("CapoSqsBroker",)


class CapoSqsBroker(SqsBroker):
    """The SQS broker over capo-sqs and capo-sns (extra ``capo``).

    It takes every argument of ``SqsBroker`` plus capo's own.

    Args:
        credentials_provider: a capo ``CredentialsProvider`` given to both clients; it wins
            over ``security``. capo's default chain (environment, assume-role, web identity,
            SSO, profile, process, ECS, EC2 metadata) when neither is given.
        retry_mode: capo's retry mode for both clients.
        retry_max_attempts: capo's attempts per call for both clients.
    """

    def __init__(
        self,
        *,
        credentials_provider: Any = None,
        retry_mode: str | None = None,
        retry_max_attempts: int | None = None,
        **kwargs: Unpack[SqsBrokerOptions],
    ) -> None:
        self._credentials_provider = credentials_provider
        self._retry_mode = retry_mode
        self._retry_max_attempts = retry_max_attempts
        super().__init__(**kwargs)

    @override
    def _make_transport(self, settings: "ConnectionSettings") -> "Transport":
        return CapoTransport(
            settings,
            credentials_provider=self._credentials_provider,
            retry_mode=self._retry_mode,
            retry_max_attempts=self._retry_max_attempts,
        )
