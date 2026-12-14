from dataclasses import dataclass, field

from faststream._internal.configs import (
    SubscriberSpecificationConfig,
    SubscriberUsecaseConfig,
)
from faststream._internal.constants import EMPTY
from faststream.middlewares.acknowledgement.config import AckPolicy

from faststream_sqs_sns.broker.config import SqsBrokerConfig
from faststream_sqs_sns.schemas import FilterPolicy, SnsTopic, SqsQueue

from .settler import FlowControl


@dataclass(kw_only=True)
class SqsSubscriberSpecificationConfig(SubscriberSpecificationConfig):
    queue: SqsQueue
    topic: SnsTopic | None
    filter_policy: FilterPolicy | None = None


@dataclass(kw_only=True)
class SqsSubscriberConfig(SubscriberUsecaseConfig):
    _outer_config: "SqsBrokerConfig" = field(default_factory=SqsBrokerConfig)

    queue: SqsQueue
    topic: SnsTopic | None
    flow_control: FlowControl
    filter_policy: FilterPolicy | None = None
    max_workers: int = 1

    @property
    def ack_policy(self) -> AckPolicy:
        if self._ack_policy is EMPTY:
            if self._outer_config.ack_policy is not EMPTY:
                return self._outer_config.ack_policy
            # A nack returns the message to the queue; its redrive policy moves a message
            # that keeps failing to the dead-letter queue.
            return AckPolicy.NACK_ON_ERROR
        return self._ack_policy
