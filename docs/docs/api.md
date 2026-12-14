# API reference

## Brokers

::: faststream_sqs_sns.SqsBroker
    options:
      members:
        - __init__
        - declare_queue
        - declare_topic
        - publish
        - publish_batch
        - request
        - ping

::: faststream_sqs_sns.CapoSqsBroker
    options:
      members:
        - __init__

::: faststream_sqs_sns.AiobotocoreSqsBroker
    options:
      members:
        - __init__

## Resources

::: faststream_sqs_sns.SqsQueue

::: faststream_sqs_sns.SnsTopic

::: faststream_sqs_sns.RedrivePolicy

::: faststream_sqs_sns.FilterPolicy

## Consuming

::: faststream_sqs_sns.FlowControl

::: faststream_sqs_sns.SqsMessage

::: faststream_sqs_sns.message.SqsBatchMessage

## Publishing

::: faststream_sqs_sns.SqsResponse

## Routers

::: faststream_sqs_sns.SqsRouter

::: faststream_sqs_sns.SqsRoute

::: faststream_sqs_sns.SqsPublisher

## Security

::: faststream_sqs_sns.AwsSecurity

## Exceptions

::: faststream_sqs_sns.exceptions

## Testing

::: faststream_sqs_sns.testing.TestSqsBroker

## Integrations

::: faststream_sqs_sns.fastapi.CapoSqsRouter

::: faststream_sqs_sns.fastapi.AiobotocoreSqsRouter

::: faststream_sqs_sns.opentelemetry.SqsTelemetryMiddleware

::: faststream_sqs_sns.prometheus.SqsPrometheusMiddleware
