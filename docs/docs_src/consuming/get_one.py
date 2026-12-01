from typing import Any

from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)

# a subscriber without a handler is read by hand
orders = broker.subscriber("orders")


async def read_one() -> Any | None:
    message = await orders.get_one(timeout=5.0)
    if message is None:
        return None
    order = await message.decode()
    await message.ack()
    return order
