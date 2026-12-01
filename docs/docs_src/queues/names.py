from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, SqsQueue

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)


@broker.subscriber("orders")
async def by_name(order: dict[str, int]) -> None: ...


@broker.subscriber("https://sqs.eu-central-1.amazonaws.com/123456789012/payments")
async def by_url(payment: dict[str, int]) -> None: ...


@broker.subscriber("arn:aws:sqs:eu-central-1:123456789012:invoices")
async def by_arn(invoice: dict[str, int]) -> None: ...


@broker.subscriber(SqsQueue("audit", wait_time=10, max_messages=5, visibility_timeout=60))
async def by_schema(event: dict[str, int]) -> None: ...
