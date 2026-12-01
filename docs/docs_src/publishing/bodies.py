import logging

from faststream import FastStream

from faststream_sqs_sns import CapoSqsBroker

broker = CapoSqsBroker(region="eu-central-1")
app = FastStream(broker)
logger = logging.getLogger(__name__)


@broker.subscriber("blobs")
async def handle(body: bytes) -> None:
    logger.info("%d bytes", len(body))


async def send() -> None:
    # not valid UTF-8: sent as base64 with the `faststream-encoding` attribute
    await broker.publish(b"\x00\xff\x10", "blobs")
    # SQS refuses an empty body: a stand-in goes out and the handler still gets b""
    await broker.publish(b"", "blobs")
