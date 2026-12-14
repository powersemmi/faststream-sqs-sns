from typing import TYPE_CHECKING, Any

from faststream._internal.endpoint.subscriber import SubscriberSpecification
from faststream.specification.asyncapi.utils import resolve_payloads
from faststream.specification.schema import (
    Message,
    Operation,
    SubscriberSpec,
)
from faststream.specification.schema.bindings import ChannelBinding, sqs

from faststream_sqs_sns.broker.config import SqsBrokerConfig
from faststream_sqs_sns.schemas import SqsQueue

from .config import SqsSubscriberSpecificationConfig

if TYPE_CHECKING:
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection


BINDING_VERSION = "0.3.0"


def queue_channel_binding(queue: SqsQueue) -> ChannelBinding:
    """The AsyncAPI SQS channel binding of a queue that already carries its router prefix.

    The Queue object of the binding has no field for FIFO content deduplication or for the
    queue attributes, so only what the binding defines is reported.
    """
    document: dict[str, Any] = {
        "name": queue.queue_name,
        "fifoQueue": bool(queue.fifo),
    }
    if queue.visibility_timeout is not None:
        document["visibilityTimeout"] = queue.visibility_timeout
    document["receiveMessageWaitTime"] = queue.wait_time
    if queue.redrive is not None:
        document["redrivePolicy"] = {
            # The binding names the dead-letter queue; a URL or an ARN is reduced to its name.
            "deadLetterQueue": {
                "name": queue.redrive.dead_letter_queue_schema.queue_name
            },
            "maxReceiveCount": queue.redrive.max_receive_count,
        }
    return ChannelBinding(
        sqs=sqs.ChannelBinding(queue=document, bindingVersion=BINDING_VERSION)
    )


class SqsSubscriberSpecification(
    SubscriberSpecification[SqsBrokerConfig, SqsSubscriberSpecificationConfig],
):
    __slots__ = ()

    def __init__(
        self,
        _outer_config: "SqsBrokerConfig",
        specification_config: "SqsSubscriberSpecificationConfig",
        calls: "CallsCollection[Any]",
    ) -> None:
        super().__init__(_outer_config, specification_config, calls)

    @property
    def queue(self) -> str:
        """The queue name, router prefix included."""
        return self.config.queue.with_prefix(self._outer_config.prefix).queue_name

    @property
    def topic(self) -> str | None:
        """The topic the queue is subscribed to, router prefix included."""
        if self.config.topic is None:
            return None
        return self.config.topic.with_prefix(self._outer_config.prefix).topic_name

    @property
    def channel_labels(self) -> list[str]:
        return [self.queue]

    @property
    def description(self) -> str | None:
        # A user's description, or the docstring of the handler, wins; the topic is named
        # only when nothing else says where the messages come from.
        described = super().description
        if described is not None or self.topic is None:
            return described
        text = f"Reads queue `{self.queue}`, subscribed to SNS topic `{self.topic}`"
        policy = self.config.filter_policy
        if policy is None:
            return text + "."
        # AsyncAPI has no SNS binding to carry the policy: the description names it.
        scope = (
            "the message body" if policy.scope == "MessageBody" else "message attributes"
        )
        return f"{text} with the filter policy `{policy.document}` on {scope}."

    def get_schema(self) -> dict[str, SubscriberSpec]:
        payloads = self.get_payloads()
        return {
            self.name: SubscriberSpec(
                address=self.queue,
                description=self.description,
                operation=Operation(
                    message=Message(
                        title=f"{self.name}:Message",
                        payload=resolve_payloads(payloads),
                    ),
                    bindings=None,
                ),
                bindings=queue_channel_binding(
                    self.config.queue.with_prefix(self._outer_config.prefix)
                ),
            ),
        }
