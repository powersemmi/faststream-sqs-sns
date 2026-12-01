import logging

from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, SnsTopic, SqsMessage, SqsQueue

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)
logger = logging.getLogger(__name__)

orders = SqsQueue(
    "orders.fifo",
    declare=True,
    # without this attribute every publish names a deduplication id
    attributes={"ContentBasedDeduplication": "true"},
)
events = SnsTopic(
    "events.fifo",
    declare=True,
    attributes={"ContentBasedDeduplication": "true"},
)


@broker.subscriber(orders, topic=events, max_workers=4)
async def handle(event: dict[str, int], msg: SqsMessage) -> None:
    # the messages of one group are handled in order, one after another
    logger.info("%s %s", msg.message_group_id, event)


async def send() -> None:
    await broker.publish({"id": 1}, orders, message_group_id="customer-42")
    await broker.publish({"id": 2}, events, message_group_id="customer-43")
