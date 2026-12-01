import logging

from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker
from faststream_sqs_sns.exceptions import BatchPublishError

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)
logger = logging.getLogger(__name__)


@broker.subscriber("orders")
async def handle(order: dict[str, int]) -> None: ...


async def send_all(orders: list[dict[str, int]]) -> list[str | None]:
    try:
        return list(await broker.publish_batch(*orders, destination="orders"))
    except BatchPublishError as error:
        # the id of each sent message and None for each failed one, in the order of the call
        for failure in error.failures:
            logger.warning(
                "message %s failed: %s %s", failure.id, failure.code, failure.message
            )
        return error.message_ids
