from faststream import FastStream

from faststream_sqs_sns import (
    CapoSqsBroker,
    RedrivePolicy,
    SnsTopic,
    SqsQueue,
)

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)

events = SnsTopic("events", declare=True)

audit = SqsQueue(
    "audit",
    declare=True,
    visibility_timeout=60,
    redrive=RedrivePolicy("audit-dlq", max_receive_count=5),
    attributes={"MessageRetentionPeriod": "86400"},
)


@broker.subscriber(audit, topic=events)
async def handle(event: dict[str, str]) -> None: ...
