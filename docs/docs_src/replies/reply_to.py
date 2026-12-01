from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)


@broker.subscriber("jobs")
async def run(job: dict[str, int]) -> dict[str, int]:
    # sent to the queue named by the message's `reply_to`
    return {"job": job["id"]}


@broker.subscriber("results")
async def collect(result: dict[str, int]) -> None: ...


async def submit() -> None:
    await broker.publish({"id": 7}, "jobs", reply_to="results")
