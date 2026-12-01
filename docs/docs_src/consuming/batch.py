import logging

from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, SqsQueue

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)
logger = logging.getLogger(__name__)


# the messages of one receive (up to `max_messages`) arrive as one list
@broker.subscriber(SqsQueue("orders", max_messages=10), batch=True)
async def bill(orders: list[dict[str, int]]) -> None:
    logger.info("%d orders", len(orders))
