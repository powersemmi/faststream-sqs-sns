from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, SnsTopic, SqsQueue

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)

shipments = broker.publisher("shipments")


@broker.subscriber(SqsQueue("orders-billing", declare=True), topic=SnsTopic("orders"))
@shipments
async def bill(order: dict[str, int]) -> dict[str, int]:
    return {"order_id": order["id"]}


@broker.subscriber("shipments")
async def ship(shipment: dict[str, int]) -> None: ...


@broker.subscriber("orders")
async def handle(order: dict[str, int]) -> None: ...
