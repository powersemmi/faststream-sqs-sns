import logging

from faststream import FastStream

from faststream_sqs_sns import AiobotocoreSqsBroker, SqsQueue

# the same handlers run on either backend: only the class of the broker changes
broker = AiobotocoreSqsBroker(region="eu-central-1")
app = FastStream(broker)
logger = logging.getLogger(__name__)


@broker.subscriber(SqsQueue("orders", declare=True))
async def bill(order: dict[str, int]) -> None:
    logger.info("billing order %s", order["id"])
