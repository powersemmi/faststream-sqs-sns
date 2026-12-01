from faststream import FastStream
from opentelemetry.sdk.trace import TracerProvider

from faststream_sqs_sns import CapoSqsBroker
from faststream_sqs_sns.opentelemetry import SqsTelemetryMiddleware

tracer_provider = TracerProvider()

broker = CapoSqsBroker(
    region="eu-central-1",
    middlewares=(SqsTelemetryMiddleware(tracer_provider=tracer_provider),),
)
app = FastStream(broker)


@broker.subscriber("orders")
async def bill(order: dict[str, int]) -> None: ...
