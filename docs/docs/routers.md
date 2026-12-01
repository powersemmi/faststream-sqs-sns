# Routers

A router groups subscribers and publishers in a module and is included into the broker.

```python title="service.py"
--8<-- "docs/docs_src/routers/router.py"
```

`SqsRouter(prefix="billing-")` prepends the prefix to the queue and topic names it declares: the
handler above reads `billing-orders` and publishes to `billing-receipts`. A URL or an ARN keeps
its value.

## SqsRoute and SqsPublisher

`SqsRoute` registers a handler without a decorator: it takes the function, the queue and the
same options as `@broker.subscriber`. `SqsPublisher` is a publisher registration that a route
passes in `publishers=`. Routes go to the router's `handlers=`; routers nest with `routers=`.

Routers work with either broker class.

## Options of the router

`SqsRouter` also accepts `dependencies`, `middlewares`, `parser`, `decoder`, `ack_policy` and
`include_in_schema`. They apply to everything the router declares.
