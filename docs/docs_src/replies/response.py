from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker, SqsResponse

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)


@broker.subscriber("jobs.fifo")
async def run(job: dict[str, str]) -> SqsResponse:
    return SqsResponse(
        {"done": True},
        headers={"worker": "w1"},
        message_group_id=job["owner"],
        deduplication_id=job["id"],
    )


@broker.subscriber("results.fifo")
async def collect(result: dict[str, bool]) -> None: ...
