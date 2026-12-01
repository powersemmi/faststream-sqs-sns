import logging

from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, SqsMessage

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)
logger = logging.getLogger(__name__)


@broker.subscriber("orders")
async def bill(order: dict[str, int], msg: SqsMessage) -> None:
    # how many times SQS handed this message out, this delivery included
    if msg.receive_count > 1:
        logger.info(
            "order %s: delivery %d from %s, sent at %s",
            order["id"],
            msg.receive_count,
            msg.queue,
            msg.sent_timestamp,
        )
