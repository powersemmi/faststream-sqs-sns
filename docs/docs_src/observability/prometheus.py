from faststream import FastStream
from prometheus_client import CollectorRegistry, make_asgi_app

from faststream_sqs_sns import CapoSqsBroker
from faststream_sqs_sns.prometheus import SqsPrometheusMiddleware

registry = CollectorRegistry()

broker = CapoSqsBroker(
    region="eu-central-1",
    middlewares=(SqsPrometheusMiddleware(registry=registry, app_name="billing"),),
)
app = FastStream(broker)

# serve the metrics on any ASGI server
metrics_app = make_asgi_app(registry)


@broker.subscriber("orders")
async def bill(order: dict[str, int]) -> None: ...
