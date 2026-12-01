# Consuming

A handler is a function decorated with `@broker.subscriber`. It receives the decoded body and
any FastStream dependencies.

```python title="service.py"
--8<-- "docs/docs_src/consuming/handler.py"
```

`msg` is the `SqsMessage` of the delivery. It carries `receive_count`, `message_group_id`,
`sent_timestamp` and `queue`. The attributes of the message are its headers.

## Polling

A subscriber long-polls its queue: each receive waits up to `wait_time` seconds (20 by default)
for a message. `FlowControl(polls=...)` runs several poll loops at once. A poll asks only for the
free slots of the [in-flight cap](visibility-and-flow-control.md#the-in-flight-cap), so a slow
handler stops the polling and messages never age unseen.

When a poll fails with a retryable error (throttling, a timeout, a connection failure), the
subscriber logs a warning and retries with a growing delay, from 0.1 to 10 seconds with jitter.
The delay resets on the first poll that succeeds. A queue that does not exist, or access that the
service denies, stops the subscriber with an error log.

## Acknowledgement

The default policy is `AckPolicy.NACK_ON_ERROR`: the message is deleted when the handler returns
and made visible again when it raises. SQS maps the settlements this way:

| Settlement | What SQS does |
| --- | --- |
| ack | The message is deleted. |
| nack | The visibility timeout is set to zero and the message is available at once. Its receive count grows. |
| reject | The message is deleted. SQS has no reject. |

A failed message returns to the queue until its receive count passes the
[redrive policy](declaring-resources.md#redrivepolicy) and the queue moves it to the dead-letter
queue. That is how a poison message leaves a queue.

The policy is set per subscriber with `ack_policy=` or for the broker with
`CapoSqsBroker(ack_policy=...)`. Each message settles once; a later call does nothing.

Settlements are batched: deletes and visibility changes go out when 10 are waiting or 50 ms after
the first, whichever comes first. `ack()` returns once the entry is queued and does not wait for
the service.

## Manual settlement

With `AckPolicy.MANUAL` the handler settles the message.

```python title="service.py"
--8<-- "docs/docs_src/consuming/manual_ack.py"
```

## Receive count

`msg.receive_count` counts how many times SQS handed the message out, the current delivery
included. A handler may use it to stop retrying a message that keeps failing.

SQS can also hand a message out without a handler ever seeing it. A receive that the service
answered but the client never read leaves up to 10 messages invisible until their visibility
timeout runs out, and they return with `receive_count + 1`. This happens when a poll is cancelled
in flight, and when the SDK retries a `ReceiveMessage` after a 5xx response. Any SQS client
behaves this way. The redrive count includes these receives, so set `max_receive_count` with some
room.

## Batch subscribers

With `batch=True` the messages of one receive reach the handler as one list, at most
`max_messages` of them. The handler's `msg` is an `SqsBatchMessage`; `receive_counts` and
`message_group_ids` hold the per-message fields, and `ack()`, `nack()` and `reject()` settle every
message of the batch.

```python title="service.py"
--8<-- "docs/docs_src/consuming/batch.py"
```

## Concurrency

By default a subscriber handles one message at a time. `max_workers` handles that many at once.
On a [FIFO queue](fifo-queues.md#concurrent-subscribers) the messages of one group still run in
order.

A batch subscriber (`batch=True`) handles one batch at a time, as upstream FastStream's batch
subscribers do: it ignores `max_workers` and warns with a `RuntimeWarning`. More batches run in
parallel with more poll loops, `FlowControl(polls=...)`: each loop hands its own receive to the
handler.

## Reading messages without a handler

A subscriber without a handler is read by hand. `get_one` receives one message and returns
`None` when none arrives within the timeout. The message is held and its visibility extended like
any other.

```python title="service.py"
--8<-- "docs/docs_src/consuming/get_one.py"
```

Iterating the subscriber reads a stream of messages:

```python title="service.py"
--8<-- "docs/docs_src/consuming/iterate.py"
```

The messages are settled by hand, as no handler stands behind them.

## The SNS JSON envelope

A queue subscribed to a topic with raw delivery receives the message as it was published. The
broker subscribes a declared queue that way. A queue that someone else subscribed without raw
delivery receives an SNS envelope: a JSON document whose `Message` field holds the body and whose
`MessageAttributes` field holds the attributes.

The broker leaves the envelope as it is. A custom `parser` unwraps it. The parser calls the
original parser first and then replaces the body and the headers:

```python title="service.py"
--8<-- "docs/docs_src/consuming/envelope.py"
```

The handler receives the inner message and the attributes of the envelope as headers:

```python title="test_consuming.py"
--8<-- "tests/docs/consuming/test_consuming.py:envelope"
```

`parser=` on the broker applies the parser to every subscriber.

## Shutdown

Cancelling a long poll does not cancel it on the server: a message the server hands to the dead
request stays invisible until its visibility timeout. So `stop()` works in this order:

1. No subscriber issues a new `ReceiveMessage`. Every subscriber stops at the same time.
2. Messages received before the stop and still waiting for a worker go back to the queue at once,
   with visibility 0.
3. Polls in flight and running handlers are awaited together, under one deadline: the broker's
   `graceful_timeout`. A message that a poll returns after the stop goes back at once, with
   visibility 0, and never reaches a handler.
4. When the deadline passes, the polls and handlers still running are cancelled.
5. The pending deletes and visibility changes are sent, and any message still held goes back,
   before the clients close.

So `stop()` takes at most `graceful_timeout` plus the last settlement calls: one batch call per 10
pending entries, sent concurrently. `graceful_timeout` is 25 seconds by default, so one 20-second
long poll finishes within it, and the default fits the 30-second grace period of Kubernetes. A
poll cancelled at the deadline leaves its messages invisible until their visibility timeout. The
stop log names how many polls were cancelled.
