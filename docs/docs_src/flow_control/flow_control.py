from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, FlowControl, SqsQueue

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)


@broker.subscriber(
    SqsQueue("orders", visibility_timeout=60),
    flow_control=FlowControl(
        polls=2,
        max_in_flight=50,
        settle_wait=0.1,
        max_hold=7200.0,
    ),
    max_workers=10,
)
async def bill(order: dict[str, int]) -> None: ...
