import json
import logging
from collections.abc import Awaitable, Callable

from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, SqsMessage, SqsQueue
from faststream_sqs_sns.message import SqsRawMessage


async def unwrap_sns(
    raw: SqsRawMessage,
    original_parser: Callable[[SqsRawMessage], Awaitable[SqsMessage]],
) -> SqsMessage:
    """Read the SNS JSON envelope of a queue subscribed without raw delivery."""
    message = await original_parser(raw)
    envelope = json.loads(message.body)  # ruff: ignore[banned-api]
    if isinstance(envelope, dict) and envelope.get("Type") == "Notification":
        message.body = str(envelope["Message"]).encode()
        for name, attribute in envelope.get("MessageAttributes", {}).items():
            message.headers[name] = attribute["Value"]
    return message


broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)
logger = logging.getLogger(__name__)


# the queue is subscribed to the topic elsewhere, with raw delivery off
@broker.subscriber(SqsQueue("audit"), parser=unwrap_sns)
async def audit(event: dict[str, str], msg: SqsMessage) -> None:
    logger.info("%s %s", event, msg.headers.get("origin"))
