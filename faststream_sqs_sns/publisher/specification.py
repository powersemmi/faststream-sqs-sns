from faststream._internal.endpoint.publisher import PublisherSpecification
from faststream.specification.asyncapi.utils import resolve_payloads
from faststream.specification.schema import (
    Message,
    Operation,
    PublisherSpec,
)
from faststream.specification.schema.bindings import OperationBinding, sqs

from faststream_sqs_sns.broker.config import SqsBrokerConfig
from faststream_sqs_sns.response import destination_name
from faststream_sqs_sns.schemas import SnsTopic
from faststream_sqs_sns.subscriber.specification import (
    BINDING_VERSION,
    queue_channel_binding,
)

from .config import SqsPublisherSpecificationConfig


class SqsPublisherSpecification(
    PublisherSpecification[SqsBrokerConfig, SqsPublisherSpecificationConfig],
):
    __slots__ = ()

    @property
    def address(self) -> str:
        """The queue or topic name, router prefix included."""
        destination = self.config.destination.with_prefix(self._outer_config.prefix)
        return destination_name(destination)

    @property
    def is_topic(self) -> bool:
        return isinstance(self.config.destination, SnsTopic)

    @property
    def name(self) -> str:
        if self.config.title_:
            return self.config.title_
        return f"{self.address}:Publisher"

    def get_schema(self) -> dict[str, PublisherSpec]:
        payloads = self.get_payloads()
        destination = self.config.destination.with_prefix(self._outer_config.prefix)
        description: str | None
        if isinstance(destination, SnsTopic):
            # AsyncAPI has no SNS binding: the topic is documented by its address and a
            # description only.
            description = self.config.description_ or f"SNS topic {self.address}"
            operation_bindings = None
            channel_bindings = None
        else:
            description = self.config.description_
            operation_bindings = OperationBinding(
                sqs=sqs.OperationBinding(bindingVersion=BINDING_VERSION)
            )
            channel_bindings = queue_channel_binding(destination)
        return {
            self.name: PublisherSpec(
                address=self.address,
                description=description,
                operation=Operation(
                    message=Message(
                        title=f"{self.name}:Message",
                        payload=resolve_payloads(payloads, "Publisher"),
                    ),
                    bindings=operation_bindings,
                ),
                bindings=channel_bindings,
            ),
        }
