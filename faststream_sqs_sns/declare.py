"""Queue URL and topic ARN resolution, and opt-in declaration of queues and topics."""

from typing import TYPE_CHECKING, Any

from faststream._internal._compat import json_dumps, json_loads
from faststream.exceptions import SetupError

from faststream_sqs_sns.exceptions import SqsServiceError, TopicNotFoundError
from faststream_sqs_sns.schemas import SnsTopic, SqsQueue, topic_arn

if TYPE_CHECKING:
    from faststream_sqs_sns._transport import Transport

__all__ = ("Resolver", "declare_queue", "declare_topic", "subscribe_queue")

POLICY_VERSION = "2012-10-17"


async def declare_queue(transport: "Transport", queue: SqsQueue) -> str:
    """Create a queue unless it exists, its dead-letter queue first; returns the URL.

    Creation is idempotent for equal attributes; for different ones SQS refuses with
    ``QueueNameExists``. An existing queue's attributes are never overwritten.
    """
    dead_letter_arn = None
    if queue.redrive is not None:
        dlq = queue.redrive.dead_letter_queue_schema
        if dlq.is_arn:
            dead_letter_arn = dlq.name
        else:
            if dlq.is_url:
                dlq_url = dlq.name
            else:
                # SQS refuses a redrive policy whose target does not exist yet.
                dlq_url = await transport.create_queue(
                    dlq.queue_name, dlq.declare_attributes()
                )
            attributes = await transport.get_queue_attributes(dlq_url, ["QueueArn"])
            dead_letter_arn = attributes["QueueArn"]
    return await transport.create_queue(
        queue.queue_name, queue.declare_attributes(dead_letter_arn)
    )


async def declare_topic(transport: "Transport", topic: SnsTopic) -> str:
    """Create a topic unless it exists; returns the ARN."""
    return await transport.create_topic(topic.topic_name, topic.declare_attributes())


def _statement(sid: str, queue_arn: str, topic: str) -> dict[str, Any]:
    return {
        "Sid": sid,
        "Effect": "Allow",
        "Principal": {"Service": "sns.amazonaws.com"},
        "Action": "sqs:SendMessage",
        "Resource": queue_arn,
        "Condition": {"ArnEquals": {"aws:SourceArn": topic}},
    }


async def subscribe_queue(
    transport: "Transport",
    queue_url: str,
    queue: SqsQueue,
    topic: SnsTopic,
    topic_arn_: str,
) -> None:
    """Let the topic send to the queue and subscribe the queue with raw delivery.

    The queue policy is merged, not replaced: one statement per topic is added unless an
    identical one exists. The read and the write are separate calls, so two processes adding
    different topics to one queue at the same moment can lose a statement.
    """
    if queue.fifo != topic.fifo:
        msg = (
            f"Queue {queue.queue_name!r} and topic {topic.topic_name!r} differ in FIFO: a FIFO "
            "topic delivers to FIFO queues only"
        )
        raise SetupError(msg)

    attributes = await transport.get_queue_attributes(queue_url, ["QueueArn", "Policy"])
    queue_arn = attributes["QueueArn"]
    policy: dict[str, Any] = (
        json_loads(attributes["Policy"])
        if attributes.get("Policy")
        else {"Version": POLICY_VERSION, "Statement": []}
    )
    statements = policy.get("Statement", [])
    if isinstance(statements, dict):
        statements = [statements]
    sid = f"faststream-sns-{topic.topic_name}"
    wanted = _statement(sid, queue_arn, topic_arn_)
    if wanted not in statements:
        statements = [s for s in statements if s.get("Sid") != sid]
        statements.append(wanted)
        policy["Statement"] = statements
        policy.setdefault("Version", POLICY_VERSION)
        await transport.set_queue_attributes(
            queue_url, {"Policy": json_dumps(policy).decode()}
        )
    await transport.subscribe_queue(topic_arn_, queue_arn)


class Resolver:
    """Queue URLs and topic ARNs, each resolved once per broker connection."""

    __slots__ = ("_account_id", "_listed", "_queues", "_topics", "transport")

    def __init__(self, transport: "Transport", *, account_id: str | None) -> None:
        self.transport = transport
        self._account_id = account_id
        self._queues: dict[str, str] = {}
        self._topics: dict[str, str] = {}
        self._listed: dict[str, str] | None = None

    async def queue_url(self, queue: SqsQueue) -> str:
        """The queue's URL.

        A URL is used as is, a declared queue comes from CreateQueue, a name or an ARN from
        GetQueueUrl.
        """
        if queue.is_url:
            return queue.name
        if (url := self._queues.get(queue.name)) is not None:
            return url
        if queue.declare:
            url = await declare_queue(self.transport, queue)
        elif queue.is_arn:
            url = await self.transport.get_queue_url(queue.queue_name, queue.account_id)
        else:
            url = await self.transport.get_queue_url(queue.name)
        self._queues[queue.name] = url
        return url

    async def topic_arn(self, topic: SnsTopic) -> str:
        """The topic's ARN.

        An ARN is used as is; a name comes from CreateTopic when declared, from the broker's
        ``account_id``, or from one ListTopics pass.
        """
        if topic.is_arn:
            return topic.name
        if (arn := self._topics.get(topic.name)) is not None:
            return arn
        if topic.declare:
            arn = await declare_topic(self.transport, topic)
        elif self._account_id:
            arn = topic_arn(self.transport.region, self._account_id, topic.name)
        else:
            arn = await self._find_topic(topic.name)
        self._topics[topic.name] = arn
        return arn

    async def _find_topic(self, name: str) -> str:
        if self._listed is None:
            listed: dict[str, str] = {}
            try:
                async for arn in self.transport.list_topic_arns():
                    listed[arn.rsplit(":", 1)[-1]] = arn
            except SqsServiceError as e:
                msg = (
                    f"Topic {name!r} could not be found: ListTopics failed ({e.code}). Pass "
                    "the topic ARN, or the broker's account_id to build it"
                )
                raise TopicNotFoundError(msg) from e
            self._listed = listed
        if (found := self._listed.get(name)) is None:
            msg = (
                f"Topic {name!r} does not exist. Declare it, pass its ARN, or the broker's "
                "account_id to build the ARN without listing topics"
            )
            raise TopicNotFoundError(msg)
        return found
