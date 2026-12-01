# FIFO queues

A queue whose name ends in `.fifo` keeps the order of messages inside a message group and
deduplicates messages.

```python title="service.py"
--8<-- "docs/docs_src/fifo/service.py"
```

## Groups

Every message to a FIFO queue or topic needs a `message_group_id`. The service hands out the
messages of one group in order, and it hands out no further message of a group while one of that
group is in flight. So the messages of one group are handled one after another, and different
groups run in parallel.

```python title="test_fifo.py"
--8<-- "tests/docs/fifo/test_fifo.py:group"
```

A receive can return several messages of one group, in order. Settle every message of a FIFO
queue: an unsettled message locks its group until its visibility timeout runs out.

## Concurrent subscribers

A subscriber with `max_workers > 1` on a FIFO queue dispatches by group. The messages of one
group from one receive form a run that one worker handles in order. Different groups run in
parallel.

When a message of a run is nacked, by the handler or by `NACK_ON_ERROR`, the rest of the run goes
back to the queue with visibility 0 without being handled, so the order of the group holds on
redelivery. A rejected message does not stop its run: it is dropped and the rest keep their
order.

A [batch subscriber](consuming.md#batch-subscribers) gets the receive in the order of the service,
and settles it as a whole.

## Deduplication

A message to a FIFO queue also needs a `deduplication_id`, unless the queue deduplicates by
content. Set `ContentBasedDeduplication` in the `attributes` of the declaration, as the example
above does, and SQS derives the id from the body. SQS drops a message whose id it has seen in the
last five minutes.

```python title="service.py"
--8<-- "docs/docs_src/fifo/deduplication.py"
```

## Topics

A FIFO topic is named with the `.fifo` suffix, takes a `message_group_id` and deduplicates the
same way, with `ContentBasedDeduplication` on the topic. It delivers only to FIFO queues. A
declaration that joins a FIFO side with a standard one raises `SetupError`.

`delay` is not available for FIFO queues and topics.
