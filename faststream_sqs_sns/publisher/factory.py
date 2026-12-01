from typing import TYPE_CHECKING, Any

from faststream_sqs_sns.response import as_destination

from .config import SqsPublisherConfig, SqsPublisherSpecificationConfig
from .specification import SqsPublisherSpecification
from .usecase import SqsPublisher

if TYPE_CHECKING:
    from faststream_sqs_sns.broker.config import SqsBrokerConfig
    from faststream_sqs_sns.schemas import SnsTopic, SqsQueue


def create_publisher(
    *,
    destination: "str | SqsQueue | SnsTopic",
    headers: dict[str, Any] | None,
    message_group_id: str | None,
    # Publisher args
    broker_config: "SqsBrokerConfig",
    # AsyncAPI args
    schema_: Any | None,
    title_: str | None,
    description_: str | None,
    include_in_schema: bool,
) -> SqsPublisher:
    target = as_destination(destination)

    publisher_config = SqsPublisherConfig(
        destination=target,
        headers=headers,
        message_group_id=message_group_id,
        _outer_config=broker_config,
    )

    specification = SqsPublisherSpecification(
        _outer_config=broker_config,
        specification_config=SqsPublisherSpecificationConfig(
            destination=target,
            schema_=schema_,
            title_=title_,
            description_=description_,
            include_in_schema=include_in_schema,
        ),
    )

    return SqsPublisher(publisher_config, specification)
