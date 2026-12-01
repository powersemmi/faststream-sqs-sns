# Observability

## OpenTelemetry

`SqsTelemetryMiddleware` traces and measures publishes and deliveries. Install the `otel` extra.

```python title="service.py"
--8<-- "docs/docs_src/observability/otel.py"
```

The spans carry `messaging.system` set to `aws_sqs`, `messaging.destination.name` (the queue or
topic name), `messaging.message.id`, `messaging.message.conversation_id` (the correlation id),
the body size, and the message count for batch subscribers and `publish_batch`.

The middleware takes `tracer_provider`, `meter_provider`, `meter` and `include_messages_counters`,
as FastStream's `TelemetryMiddleware` does.

## Prometheus

`SqsPrometheusMiddleware` exports the metrics of publishes and deliveries to a Prometheus
registry. Install the `prometheus` extra.

```python title="service.py"
--8<-- "docs/docs_src/observability/prometheus.py"
```

The middleware takes `registry`, `app_name`, `metrics_prefix`, `received_messages_size_buckets`
and `custom_labels`, as FastStream's `PrometheusMiddleware` does. Destinations carry the same
names as in the traces.
