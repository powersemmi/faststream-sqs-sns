import logging

from faststream import FastStream

from faststream_sqs_sns import AwsSecurity, CapoSqsBroker, SnsTopic, SqsQueue

broker = CapoSqsBroker(
    region="us-east-1",
    endpoint_url="http://localhost:4566",
    # LocalStack accepts any key pair
    security=AwsSecurity("test", "test"),
)
app = FastStream(broker)
logger = logging.getLogger(__name__)


@broker.subscriber(
    SqsQueue("orders-billing", declare=True),
    topic=SnsTopic("orders", declare=True),
)
async def bill(order: dict[str, int]) -> None:
    logger.info("billing order %s", order["id"])


@app.after_startup
async def place_order() -> None:
    await broker.publish({"id": 1}, SnsTopic("orders"))
