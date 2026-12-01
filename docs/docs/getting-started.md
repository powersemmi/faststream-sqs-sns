# Getting started

A service is a broker, a `FastStream` app and handlers.

```python title="service.py"
--8<-- "docs/docs_src/getting_started/service.py"
```

The handler reads the queue `orders`. `declare=True` creates the queue at startup when it does
not exist. The broker is built without any network call; it connects when the app starts.

## Run the service

Install the `capo` and `cli` extras, then start the app with the `faststream` command:

```shell
pip install "faststream-sqs-sns[capo,cli]"
faststream run service:app
```

The broker finds credentials and the region the way the AWS tools do: environment variables, the
shared config, or the role of the host. [LocalStack and credentials](localstack-and-credentials.md)
shows how to run against LocalStack and how to pass keys. To run it against AWS, give the
service permission to call `sqs:CreateQueue`, `sqs:GetQueueUrl`, `sqs:GetQueueAttributes`, `sqs:ReceiveMessage`,
`sqs:DeleteMessage`, `sqs:ChangeMessageVisibility` and `sqs:SendMessage`.

## Pick the other backend

`AiobotocoreSqsBroker` takes the same arguments and runs the same handlers:

```python title="service.py"
--8<-- "docs/docs_src/getting_started/aiobotocore.py"
```

Install `faststream-sqs-sns[aiobotocore]` for it. [Choosing a backend](choosing-a-backend.md)
lists what differs.

## Test the service

`TestSqsBroker` runs the handlers in process:

```python title="test_service.py"
--8<-- "tests/docs/getting_started/test_service.py:test"
```

Read [Testing](testing.md) for the routing and validation rules of the in-process broker.
