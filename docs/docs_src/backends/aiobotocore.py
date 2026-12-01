from botocore.config import Config
from faststream import FastStream

from faststream_sqs_sns import AiobotocoreSqsBroker

broker = AiobotocoreSqsBroker(
    region="eu-central-1",
    # merged over the timeouts and the pool size the broker computes
    config=Config(retries={"max_attempts": 5}),
)
app = FastStream(broker)


@broker.subscriber("orders")
async def bill(order: dict[str, int]) -> None: ...
