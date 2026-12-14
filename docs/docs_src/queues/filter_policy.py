from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, FilterPolicy, SnsTopic, SqsQueue

broker = CapoSqsBroker(region="eu-central-1", account_id="123456789012")
app = FastStream(broker)


# a mapping is matched on the message attributes, that is the headers
@broker.subscriber(
    SqsQueue("orders", declare=True),
    topic=SnsTopic("events", declare=True),
    filter_policy={"kind": ["order"]},
)
async def orders(event: dict[str, dict[str, int]]) -> None: ...


# the body scope matches the keys of a JSON object body, nested keys included
@broker.subscriber(
    SqsQueue("large-orders", declare=True),
    topic=SnsTopic("events", declare=True),
    filter_policy=FilterPolicy(
        {"order": {"total": [{"numeric": [">", 1000]}]}}, scope="MessageBody"
    ),
)
async def large_orders(event: dict[str, dict[str, int]]) -> None: ...


async def publish_events() -> None:
    await broker.publish(
        {"order": {"total": 50}}, SnsTopic("events"), headers={"kind": "order"}
    )
    await broker.publish(
        {"order": {"total": 5000}}, SnsTopic("events"), headers={"kind": "order"}
    )
    await broker.publish(
        {"refund": {"total": 20}}, SnsTopic("events"), headers={"kind": "refund"}
    )
