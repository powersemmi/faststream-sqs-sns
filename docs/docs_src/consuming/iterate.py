from typing import Any

from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)

orders = broker.subscriber("orders")


async def read_all() -> list[Any]:
    received: list[Any] = []
    async for message in orders:
        received.append(await message.decode())
        await message.ack()
        if len(received) == 3:
            break
    return received
