from faststream import FastStream

from faststream_sqs_sns import (
    CapoSqsBroker,
    SqsPublisher,
    SqsRoute,
    SqsRouter,
)

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)

router = SqsRouter(prefix="billing-")


@router.subscriber("orders")
@router.publisher("receipts")
async def bill(order: dict[str, int]) -> dict[str, int]:
    return {"order_id": order["id"]}


async def notify(receipt: dict[str, int]) -> None: ...


# routes declare handlers without a decorator
routes = SqsRouter(
    prefix="shop-",
    handlers=(
        SqsRoute(
            notify,
            "receipts",
            publishers=(SqsPublisher("notifications"),),
        ),
    ),
)

broker.include_router(router)
broker.include_router(routes)
