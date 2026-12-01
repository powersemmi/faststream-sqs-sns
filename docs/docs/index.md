# faststream-sqs-sns

An [Amazon SQS](https://aws.amazon.com/sqs/) broker for
[FastStream](https://faststream.ag2.ai/), with [SNS](https://aws.amazon.com/sns/) fan-out
publishing, maintained by the community.

```python title="service.py"
--8<-- "docs/docs_src/home/service.py"
```

```shell
faststream run service:app
```

The handler reads the `orders-billing` queue, which the broker subscribes to the `orders` topic.
It decodes the JSON body into `Order`, deletes the message once the handler returns, and sends
its result to the `shipments` queue.

## Install

Pick the client library the broker talks to AWS with. Both are extras:

=== "capo"

    ```shell
    pip install "faststream-sqs-sns[capo]"
    ```

=== "aiobotocore"

    ```shell
    pip install "faststream-sqs-sns[aiobotocore]"
    ```

=== "uv"

    ```shell
    uv add "faststream-sqs-sns[capo]"
    ```

The package needs Python 3.10 or newer and FastStream 0.7. `CapoSqsBroker` needs the `capo`
extra and `AiobotocoreSqsBroker` the `aiobotocore` extra. The other extras are `otel`
(OpenTelemetry), `prometheus` and `cli` (the `faststream` command):

```shell
pip install "faststream-sqs-sns[capo,cli,otel,prometheus]"
```

[Choosing a backend](choosing-a-backend.md) compares the two.

## What you get

- Subscribers long-poll a queue and keep each message invisible to other consumers until the
  handler settles it.
- Publishers send to a queue or to an SNS topic, one message or a batch, with attributes, FIFO
  group and deduplication ids and delays.
- Queues, topics, redrive policies and the SNS subscription of a queue are created at startup
  when you declare them.
- Settlement follows the SQS model: ack deletes, nack makes the message visible again at once,
  and reject deletes it. Deletes and visibility changes travel in batches.
- Flow control bounds the messages held at once, and the broker extends the visibility of
  messages in work.
- `TestSqsBroker` runs the service in process, with the limits of the real service.
- LocalStack, the default AWS credential chain, static keys and custom endpoints are supported.
- FastAPI, OpenTelemetry, Prometheus and AsyncAPI integrations are included.

## Where to go next

- [Getting started](getting-started.md) builds a service and runs it against LocalStack.
- [Choosing a backend](choosing-a-backend.md) compares capo and aiobotocore.
- [Queues and topics](queues-and-topics.md) explains how SQS and SNS resources map to handlers.
- [Testing](testing.md) shows how to test a service without AWS.
- The [API reference](api.md) lists every public class.
