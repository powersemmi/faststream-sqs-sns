from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, SnsTopic

broker = CapoSqsBroker(region="eu-central-1", account_id="123456789012")
app = FastStream(broker)

orders = broker.publisher("orders", headers={"source": "api"})


@broker.subscriber("orders")
async def handle(order: dict[str, int]) -> None: ...


async def send() -> str:
    message_id = await broker.publish(
        {"id": 1},
        "orders",
        headers={"region": "eu"},
        correlation_id="req-1",
    )
    await broker.publish({"id": 2}, SnsTopic("events"))
    # a publisher object keeps its defaults for every call
    await orders.publish({"id": 3})
    return message_id
