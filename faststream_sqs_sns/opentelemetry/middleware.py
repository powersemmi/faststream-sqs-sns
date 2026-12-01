from faststream.opentelemetry.middleware import TelemetryMiddleware
from opentelemetry.metrics import Meter, MeterProvider
from opentelemetry.trace import TracerProvider

from faststream_sqs_sns.opentelemetry.provider import SqsTelemetrySettingsProvider
from faststream_sqs_sns.response import SqsPublishCommand

__all__ = ("SqsTelemetryMiddleware",)


class SqsTelemetryMiddleware(TelemetryMiddleware[SqsPublishCommand]):
    """Traces and measures SQS and SNS publishes and SQS deliveries with OpenTelemetry."""

    def __init__(
        self,
        *,
        tracer_provider: TracerProvider | None = None,
        meter_provider: MeterProvider | None = None,
        meter: Meter | None = None,
        include_messages_counters: bool = True,
    ) -> None:
        super().__init__(
            settings_provider_factory=lambda _: SqsTelemetrySettingsProvider(),
            tracer_provider=tracer_provider,
            meter_provider=meter_provider,
            meter=meter,
            include_messages_counters=include_messages_counters,
        )
