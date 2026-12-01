from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Optional

from faststream._internal.configs import BrokerConfig
from faststream._internal.parser import DefaultCodec
from faststream.exceptions import IncorrectState

from faststream_sqs_sns.declare import Resolver
from faststream_sqs_sns.publisher.producer import FakeSqsProducer

if TYPE_CHECKING:
    from faststream_sqs_sns._transport import Transport
    from faststream_sqs_sns.publisher.producer import SqsProducer


@dataclass(kw_only=True)
class SqsBrokerConfig(BrokerConfig):
    account_id: str | None = None

    producer: "SqsProducer" = field(default_factory=FakeSqsProducer)
    _resolver: Optional["Resolver"] = field(default=None, init=False, repr=False)

    @property
    def resolver(self) -> "Resolver":
        """Queue URLs and topic ARNs of the current connection."""
        if self._resolver is None:
            msg = "The SQS broker is not connected. Call connect() first."
            raise IncorrectState(msg)
        return self._resolver

    @property
    def transport(self) -> "Transport":
        return self.resolver.transport

    @property
    def connected(self) -> bool:
        return self._resolver is not None

    def connect(self, transport: "Transport", *, account_id: str | None = None) -> None:
        self._resolver = Resolver(transport, account_id=account_id or self.account_id)
        self.producer.connect(
            self._resolver,
            serializer=self.fd_config._serializer,
            codec=self.broker_codec or DefaultCodec(),
        )

    def disconnect(self) -> None:
        self._resolver = None
        self.producer.disconnect()
