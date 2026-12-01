from fastapi import FastAPI

from faststream_sqs_sns.fastapi import AiobotocoreSqsRouter

router = AiobotocoreSqsRouter(region="eu-central-1")


@router.subscriber("orders-billing")
async def bill(order: dict[str, int]) -> None: ...


app = FastAPI()
app.include_router(router)
