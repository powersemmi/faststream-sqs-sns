import warnings
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from faststream._internal.endpoint.subscriber.call_item import CallsCollection
from faststream.exceptions import SetupError

from faststream_sqs_sns.schemas import FilterPolicy, SnsTopic, SqsQueue

from .config import SqsSubscriberConfig, SqsSubscriberSpecificationConfig
from .settler import FlowControl
from .specification import SqsSubscriberSpecification
from .usecase import SqsBatchSubscriber, SqsConcurrentSubscriber, SqsDefaultSubscriber

if TYPE_CHECKING:
    from faststream.middlewares import AckPolicy

    from faststream_sqs_sns.broker.config import SqsBrokerConfig

SubscriberType = SqsDefaultSubscriber | SqsConcurrentSubscriber | SqsBatchSubscriber


def create_subscriber(
    *,
    queue: str | SqsQueue,
    topic: str | SnsTopic | None,
    batch: bool,
    filter_policy: FilterPolicy | Mapping[str, Any] | None = None,
    flow_control: FlowControl | None,
    # Subscriber args
    ack_policy: "AckPolicy",
    no_reply: bool,
    config: "SqsBrokerConfig",
    max_workers: int = 1,
    # AsyncAPI args
    title_: str | None = None,
    description_: str | None = None,
    include_in_schema: bool = True,
) -> SubscriberType:
    queue_ = queue if isinstance(queue, SqsQueue) else SqsQueue(queue)
    topic_ = topic if topic is None or isinstance(topic, SnsTopic) else SnsTopic(topic)
    if filter_policy is None or isinstance(filter_policy, FilterPolicy):
        filter_policy_ = filter_policy
    else:
        filter_policy_ = FilterPolicy(filter_policy)
    if filter_policy_ is not None and topic_ is None:
        msg = "filter_policy filters what a topic delivers: it needs topic"
        raise SetupError(msg)

    if max_workers < 1:
        msg = "max_workers must be at least 1"
        raise SetupError(msg)
    if batch and max_workers > 1:
        # upstream Kafka's rule: a batch subscriber consumes one batch at a time; more
        # batches in parallel come from FlowControl.polls
        warnings.warn(
            "The `max_workers` option is ignored by a batch subscriber.",
            RuntimeWarning,
            # the caller of `broker.subscriber()`
            stacklevel=3,
        )
        max_workers = 1

    subscriber_config = SqsSubscriberConfig(
        queue=queue_,
        topic=topic_,
        filter_policy=filter_policy_,
        flow_control=flow_control or FlowControl(),
        max_workers=max_workers,
        no_reply=no_reply,
        _outer_config=config,
        _ack_policy=ack_policy,
    )

    specification_config = SqsSubscriberSpecificationConfig(
        queue=queue_,
        topic=topic_,
        filter_policy=filter_policy_,
        title_=title_,
        description_=description_,
        include_in_schema=include_in_schema,
    )

    calls = CallsCollection[Any]()
    specification = SqsSubscriberSpecification(config, specification_config, calls)

    if batch:
        return SqsBatchSubscriber(subscriber_config, specification, calls)
    if max_workers > 1:
        return SqsConcurrentSubscriber(
            subscriber_config,
            specification,
            calls,
            max_workers=max_workers,
        )
    return SqsDefaultSubscriber(subscriber_config, specification, calls)
