from typing import Any

from faststream.security import BaseSecurity
from typing_extensions import override

from faststream_sqs_sns._transport import AwsCredentials

__all__ = ("AwsSecurity", "parse_security")


class AwsSecurity(BaseSecurity):
    """A static AWS access key pair the broker signs its requests with.

    Without a security object the backend resolves credentials on its own (environment,
    shared config, instance or container role).

    Examples:
        >>> def from_keys() -> CapoSqsBroker:
        ...     security = AwsSecurity("AKIA...", "secret", session_token="token")
        ...     return CapoSqsBroker(region="eu-west-1", security=security)
    """

    __slots__ = ("access_key_id", "secret_access_key", "session_token")

    def __init__(
        self,
        access_key_id: str,
        secret_access_key: str,
        session_token: str | None = None,
    ) -> None:
        super().__init__(use_ssl=True)
        self.access_key_id = access_key_id
        self.secret_access_key = secret_access_key
        self.session_token = session_token

    @override
    def get_requirement(self) -> list[dict[str, Any]]:
        return [{"aws": []}]

    @override
    def get_schema(self) -> dict[str, dict[str, str]]:
        return {
            "aws": {
                "type": "userPassword",
                "description": "AWS access key pair, requests signed with Signature Version 4",
            }
        }

    def __repr__(self) -> str:
        # The secret and the token stay out of logs and tracebacks.
        return f"{type(self).__name__}(access_key_id={self.access_key_id!r})"


def parse_security(security: BaseSecurity | None) -> AwsCredentials | None:
    """The credentials a security object carries; ``None`` selects the default chain."""
    if security is None:
        return None
    if isinstance(security, AwsSecurity):
        return AwsCredentials(
            security.access_key_id, security.secret_access_key, security.session_token
        )
    msg = f"The SQS broker does not support {type(security).__name__}; use AwsSecurity"
    raise NotImplementedError(msg)
