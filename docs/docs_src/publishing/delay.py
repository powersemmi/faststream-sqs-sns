from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)


@broker.subscriber("reminders")
async def remind(reminder: dict[str, str]) -> None: ...


async def schedule() -> None:
    # visible to consumers after 5 minutes; standard queues only, 0 to 900 seconds
    await broker.publish({"text": "pay the bill"}, "reminders", delay=300)
