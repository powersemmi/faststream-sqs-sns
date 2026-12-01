from typing import Any

from faststream_sqs_sns.prometheus import SqsPrometheusMiddleware
from faststream_sqs_sns.prometheus.provider import SqsMetricsSettingsProvider
from tests.brokers.sqs.basic import SqsInProcessTestcaseConfig


class SqsPrometheusSettings(SqsInProcessTestcaseConfig):
    """In process: every broker goes through ``TestSqsBroker``."""

    messaging_system = "aws_sqs"

    def get_middleware(self, **kwargs: Any) -> SqsPrometheusMiddleware:
        return SqsPrometheusMiddleware(**kwargs)

    def get_settings_provider(self) -> SqsMetricsSettingsProvider:
        return SqsMetricsSettingsProvider()
