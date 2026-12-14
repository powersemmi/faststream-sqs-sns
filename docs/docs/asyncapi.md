# AsyncAPI

FastStream generates an [AsyncAPI](https://www.asyncapi.com/) document of the service.

```python title="service.py"
--8<-- "docs/docs_src/asyncapi/service.py"
```

A subscriber is a channel at its queue name, with the SQS channel binding: `name`, `fifoQueue`,
`visibilityTimeout` when set, `receiveMessageWaitTime` and, for a queue with a redrive policy,
the dead-letter queue and `maxReceiveCount`. A publisher of a queue has the same channel and an
SQS operation binding. A publisher of a topic is a channel at the topic name with the description
`SNS topic <name>`, and a subscriber with `topic=` names its topic and its filter policy in its
description.

Serve the document in the browser:

```shell
faststream docs serve service:app
```

Write it to a file:

```shell
faststream docs gen service:app
```

`title`, `description` and `include_in_schema` of subscribers and publishers set the text of the
operations. The broker's `description`, `tags`, `specification_url` and `protocol` set the
server entry. Without `specification_url` the server is `endpoint_url`, or
`https://sqs.<region>.amazonaws.com`.

With `AwsSecurity` the document describes a `userPassword` scheme: an AWS access key pair signed
with Signature Version 4. It never contains the key itself.
