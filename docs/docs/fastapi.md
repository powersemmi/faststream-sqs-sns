# FastAPI

`CapoSqsRouter` and `AiobotocoreSqsRouter` from `faststream_sqs_sns.fastapi` are FastAPI routers
that own a broker. Each takes the options of its broker class and of `fastapi.APIRouter`.

```python title="app.py"
--8<-- "docs/docs_src/fastapi/app.py"
```

Subscribers start with the FastAPI application and stop with it. `router.broker` is the broker, so
`router.broker.publish(...)` publishes from a route.

`AiobotocoreSqsRouter` is the same router over `AiobotocoreSqsBroker`:

```python title="app.py"
--8<-- "docs/docs_src/fastapi/aiobotocore.py"
```

The broker's `dependencies` are FastAPI `dependencies` here, and its `tags` are
`specification_tags`.

## Testing

Test the router with the broker it owns:

```python title="test_app.py"
--8<-- "tests/docs/fastapi/test_app.py:test"
```

The module also exports `SqsMessage`, `SqsBroker`, `Context`, `ContextRepo` and `Logger` as
FastAPI-aware annotations for handler arguments.
