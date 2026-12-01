# Replies

A message published with `reply_to="<queue>"` gets the handler's return value sent to that queue.

```python title="service.py"
--8<-- "docs/docs_src/replies/reply_to.py"
```

`reply_to` is a queue name, a queue URL or a topic ARN. The reply carries the `correlation_id`
of the request. It is an ordinary message: the caller reads it from a subscriber of the reply
queue, as `collect` does.

## SqsResponse

Return `SqsResponse` to set the headers, the FIFO fields and the delay of the reply. The same
options apply to every publisher the handler is decorated with. A reply to a FIFO queue needs
`message_group_id` and a `deduplication_id`.

```python title="service.py"
--8<-- "docs/docs_src/replies/response.py"
```

## No request/reply

`broker.request()` raises `FeatureNotSupportedException`. A request needs a reply queue for each
caller, and creating those is resource administration: a queue, its policy and its deletion for
every broker process. Publish with `reply_to` naming a queue your service consumes, and read the
answer there.
