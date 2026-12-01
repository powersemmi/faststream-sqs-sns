from faststream import AckPolicy, FastStream

from faststream_sqs_sns import CapoSqsBroker, SqsMessage

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)


@broker.subscriber("orders", ack_policy=AckPolicy.MANUAL)
async def bill(order: dict[str, int], msg: SqsMessage) -> None:
    if order["amount"] < 0:
        # deleted without redelivery
        await msg.reject()
    elif order["amount"] == 0:
        # visible again at once; its receive count grows
        await msg.nack()
    else:
        await msg.ack()
