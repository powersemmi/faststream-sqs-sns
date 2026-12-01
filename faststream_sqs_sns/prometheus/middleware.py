from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

from faststream._internal.constants import EMPTY
from faststream.prometheus.middleware import PrometheusMiddleware

from faststream_sqs_sns.message import SqsBatchRawMessage, SqsRawMessage
from faststream_sqs_sns.prometheus.provider import SqsMetricsSettingsProvider
from faststream_sqs_sns.response import SqsPublishCommand

if TYPE_CHECKING:
    from prometheus_client import CollectorRegistry

__all__ = ("SqsPrometheusMiddleware",)


class SqsPrometheusMiddleware(
    PrometheusMiddleware[SqsRawMessage | SqsBatchRawMessage, SqsPublishCommand],
):
    """Exports Prometheus metrics of SQS and SNS publishes and SQS deliveries."""

    def __init__(
        self,
        *,
        registry: "CollectorRegistry",
        app_name: str = EMPTY,
        metrics_prefix: str = "faststream",
        received_messages_size_buckets: Sequence[float] | None = None,
        custom_labels: dict[str, str | Callable[[Any], str]] | None = None,
    ) -> None:
        super().__init__(
            settings_provider_factory=lambda _: SqsMetricsSettingsProvider(),
            registry=registry,
            app_name=app_name,
            metrics_prefix=metrics_prefix,
            received_messages_size_buckets=received_messages_size_buckets,
            custom_labels=custom_labels,
        )
