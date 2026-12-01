from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, RedrivePolicy, SnsTopic, SqsQueue

broker = CapoSqsBroker(
    region="eu-central-1",
    description="Orders of the shop",
)
app = FastStream(broker)

shipments = broker.publisher("shipments", description="Orders ready to ship")
events = broker.publisher(SnsTopic("events"), description="Order events")


@broker.subscriber(
    SqsQueue(
        "orders-billing",
        visibility_timeout=60,
        redrive=RedrivePolicy("orders-dead", max_receive_count=5),
    ),
    topic=SnsTopic("orders"),
    description="Bills an order",
)
@shipments
async def bill(order: dict[str, int]) -> dict[str, int]:
    return {"order_id": order["id"]}
