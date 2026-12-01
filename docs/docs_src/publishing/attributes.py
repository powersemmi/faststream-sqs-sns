import logging

from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, SqsMessage

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)
logger = logging.getLogger(__name__)


@broker.subscriber("orders")
async def handle(order: dict[str, int], msg: SqsMessage) -> None:
    # str and number attributes arrive as str, binary attributes as bytes
    logger.info(
        "order %s: %s %s %s",
        order["id"],
        msg.headers.get("region"),
        msg.headers.get("priority"),
        msg.headers.get("trace"),
    )


async def send() -> None:
    await broker.publish(
        {"id": 1},
        "orders",
        headers={"region": "eu", "priority": 2, "trace": b"\x01\x02"},
    )
