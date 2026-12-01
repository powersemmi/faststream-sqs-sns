from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker

broker = CapoSqsBroker(region="eu-central-1", retry_max_attempts=5)
app = FastStream(broker)


@broker.subscriber("orders")
async def bill(order: dict[str, int]) -> None: ...
