# Testing

`TestSqsBroker` runs the broker in process, with no AWS service behind it. It takes either broker
class and needs neither backend's network.

```python title="test_service.py"
--8<-- "tests/docs/testing/test_service.py:bill"
```

The service under test:

```python title="service.py"
--8<-- "docs/docs_src/testing/service.py"
```

A publish reaches the handlers directly. `handler.mock` records the decoded body of each call,
and the handler's reply reaches the subscribers of its queue.

## Routing

The test broker routes the way SQS and SNS do:

- A queue publish reaches one subscriber of that queue.
- When several subscribers read one queue, they take the messages in turn.
- A topic publish fans out to every queue whose subscriber names the topic with `topic=`.
- A subscriber's `filter_policy=` decides, with SNS matching rules, which topic publishes reach
  its queue. Subscribers of one queue that name one topic with different policies raise
  `SetupError`, as only one subscription exists on SNS.
- A subscriber read by `get_one()` or iteration keeps what is published until it is read.
- A batch subscriber gets the messages the way one receive would bring them.
- Ack, nack and reject are recorded on the message. Nothing is redelivered and the receive count
  is 1. A `delay` is recorded and the message is delivered at once.

## Validation

A publish the service would reject raises `SqsServiceError` with the service's error code. The
test broker checks the sizes of a message and a batch, attribute names, values and count,
group and deduplication ids, queue and topic names, the FIFO rules and the delay range. The body
and attribute encoding is the one the real producer uses, so base64 bodies run in the test.

```python title="test_service.py"
--8<-- "tests/docs/testing/test_service.py:invalid"
```

## Destinations nobody declared

The test broker does not check topology the service did not declare. A publish to a queue or a
topic that no subscriber or publisher of the app names succeeds, and so does a read of a queue
nobody created.

```python title="test_service.py"
--8<-- "tests/docs/testing/test_service.py:undeclared"
```

A test that must prove a queue exists, or that a policy lets SNS write to it, runs against
[LocalStack](localstack-and-credentials.md#localstack).
