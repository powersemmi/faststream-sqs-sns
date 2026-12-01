from dataclasses import dataclass, field
from typing import Any

from faststream._internal.configs import (
    PublisherSpecificationConfig,
    PublisherUsecaseConfig,
)

from faststream_sqs_sns.broker.config import SqsBrokerConfig
from faststream_sqs_sns.response import Destination


@dataclass(kw_only=True)
class SqsPublisherSpecificationConfig(PublisherSpecificationConfig):
    destination: Destination


@dataclass(kw_only=True)
class SqsPublisherConfig(PublisherUsecaseConfig):
    _outer_config: "SqsBrokerConfig" = field(default_factory=SqsBrokerConfig)

    destination: Destination
    headers: dict[str, Any] | None
    message_group_id: str | None
