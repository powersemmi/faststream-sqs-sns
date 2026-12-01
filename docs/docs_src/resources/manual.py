import logging

from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, RedrivePolicy, SnsTopic, SqsQueue

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)
logger = logging.getLogger(__name__)


@app.on_startup
async def declare() -> None:
    await broker.connect()
    queue_url = await broker.declare_queue(
        SqsQueue("audit", redrive=RedrivePolicy("audit-dlq", max_receive_count=5))
    )
    topic_arn = await broker.declare_topic(SnsTopic("events"))
    logger.info("%s %s", queue_url, topic_arn)
