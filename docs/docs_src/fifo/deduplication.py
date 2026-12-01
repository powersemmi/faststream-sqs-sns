from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)


@broker.subscriber("payments.fifo")
async def handle(payment: dict[str, int]) -> None: ...


async def send() -> None:
    # SQS drops a second message with this id within five minutes
    await broker.publish(
        {"id": 1},
        "payments.fifo",
        message_group_id="customer-42",
        deduplication_id="payment-1",
    )
