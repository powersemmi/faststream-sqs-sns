from fastapi import FastAPI

from faststream_sqs_sns import SqsQueue
from faststream_sqs_sns.fastapi import CapoSqsRouter

router = CapoSqsRouter(region="eu-central-1")


@router.subscriber(SqsQueue("orders-billing", declare=True))
async def bill(order: dict[str, int]) -> None: ...


@router.post("/orders")
async def place_order(order: dict[str, int]) -> str:
    return await router.broker.publish(order, "orders-billing")


app = FastAPI()
app.include_router(router)
