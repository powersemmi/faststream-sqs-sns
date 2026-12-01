from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, SnsTopic

# a bare topic name becomes an ARN with this account; without it the broker lists the topics
broker = CapoSqsBroker(region="eu-central-1", account_id="123456789012")
app = FastStream(broker)

events = broker.publisher(SnsTopic("events"))


@broker.subscriber("audit", topic="events")
async def audit(event: dict[str, str]) -> None: ...


async def publish_events() -> None:
    await broker.publish({"kind": "created"}, SnsTopic("events"))
    await broker.publish(
        {"kind": "deleted"}, SnsTopic("arn:aws:sns:eu-central-1:123456789012:events")
    )
    await events.publish({"kind": "updated"})
