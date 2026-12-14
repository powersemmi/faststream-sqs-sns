# Queues and topics

SQS keeps queues. SNS keeps topics that deliver to queues. A subscriber reads a queue. A
publisher sends to a queue or publishes to a topic.

```python title="service.py"
--8<-- "docs/docs_src/queues/names.py"
```

## Queue names

A queue is named by its name, its URL, its ARN, or an `SqsQueue` declaration:

- A name is resolved with `GetQueueUrl` once, when the subscriber or publisher starts. The URL
  is cached on the endpoint.
- A URL is used as it is. Use it for a queue of another account.
- An ARN is resolved with the owner account the ARN names.

`SqsQueue` also sets how the subscriber reads the queue: `wait_time` (the long poll, 0 to 20
seconds, 20 by default), `max_messages` (messages of one receive, 1 to 10) and
`visibility_timeout`. The values are checked when the object is built, with no network call.
[Declaring resources](declaring-resources.md) lists the settings that create a queue.

A name ending in `.fifo` names a FIFO queue; `fifo=True` or `fifo=False` must agree with the
suffix. See [FIFO queues](fifo-queues.md).

Router prefixes apply to names only, never to a URL or an ARN.

## Topics

A publisher names an `SnsTopic` or a topic ARN. A subscriber names a topic with `topic=`: the
queue receives what is published to the topic.

```python title="service.py"
--8<-- "docs/docs_src/queues/topics.py"
```

A bare topic name becomes an ARN in this order:

1. With `declare=True` on the topic, `CreateTopic` returns the ARN.
2. With `account_id` on the broker, the ARN is built from the partition, the region and the
   account. No call is made.
3. Otherwise the broker lists the topics once, when the publisher starts, and takes the one whose
   name matches. A missing topic raises `TopicNotFoundError`. When the service denies
   `sns:ListTopics`, the error names `account_id` as the way around it.

## What `topic=` does

When the queue declares itself (`declare=True`), `topic=` subscribes the queue to the topic with
raw message delivery, and creates the topic when it declares itself too. SNS then passes the body
and the attributes to the queue unchanged, so a consumer cannot tell a topic publish from a
queue publish.

When the queue does not declare itself, `topic=` documents where its messages come from. It is
what the [AsyncAPI](asyncapi.md) document shows and what the [test broker](testing.md) uses to
fan a topic publish out to queues.

## Filter policies

A subscription filter policy lets SNS deliver only part of a topic to the queue. The messages
the policy drops never reach the queue, so they cost no receive and no delete. A subscriber sets
it with `filter_policy=` next to `topic=`:

```python title="service.py"
--8<-- "docs/docs_src/queues/filter_policy.py"
```

- A mapping is a policy on the message attributes, the SNS default. Headers travel as message
  attributes: a `str` header is a `String` attribute, an `int` or a `float` a `Number`.
- `FilterPolicy(policy, scope="MessageBody")` matches the keys of a JSON object body and takes
  nested keys.
- The policy syntax is the SNS one: exact values, `prefix`, `suffix`, `equals-ignore-case`,
  `anything-but`, `numeric`, `exists`, `cidr`, `wildcard` and `$or`. See the
  [SNS documentation](https://docs.aws.amazon.com/sns/latest/dg/sns-subscription-filter-policies.html).
- The policy is checked against the SNS constraints when the subscriber is created: five keys,
  150 combinations, 256 KB, the numeric range and precision, no nesting on attributes, and the
  form of each operator. A policy SNS would refuse raises `SetupError` before any call.
- `filter_policy=` needs `topic=`. It filters what the topic delivers; a message sent to the
  queue itself is not filtered.

When the queue declares itself, the subscription is created with the policy in the same
`Subscribe` call, so the queue never receives what the policy drops. A queue subscribed already
is brought to the policy at start with `SetSubscriptionAttributes`: a changed policy or scope
replaces the old one, and a subscriber without `filter_policy=` removes a policy an earlier
version set. SNS takes up to 15 minutes to apply a changed policy everywhere.

When the queue does not declare itself, the policy documents the subscription made elsewhere:
the [test broker](testing.md) routes topic publishes by it and the [AsyncAPI](asyncapi.md)
document names it.

A queue subscribed to a topic without raw delivery receives the SNS JSON envelope. See
[Consuming](consuming.md#the-sns-json-envelope).
