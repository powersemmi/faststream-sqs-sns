# LocalStack and credentials

## LocalStack

[LocalStack](https://www.localstack.cloud/) serves SQS and SNS on one local port. The repository
ships a `docker-compose.yaml` that starts it:

```yaml title="docker-compose.yaml"
--8<-- "docker-compose.yaml"
```

The `justfile` has the recipes you need:

| Recipe | What it does |
| --- | --- |
| `just localstack-up` | Starts LocalStack on port 4566 (set `LOCALSTACK_PORT` to change it) and waits until it is ready. |
| `just test-aws` | Runs the tests marked `aws` against LocalStack. |
| `just localstack-down` | Stops LocalStack. |

A service connects to it with `endpoint_url`. One URL serves both SQS and SNS. LocalStack accepts
any key pair, so the example passes `AwsSecurity("test", "test")`. A queue and a topic declared
with `declare=True` are created at startup, so LocalStack needs no setup:

```python title="service.py"
--8<-- "docs/docs_src/localstack/service.py"
```

```shell
just localstack-up
faststream run service:app
```

`endpoint_url` also points the broker at a VPC endpoint of AWS.

## Credentials

Without a security object the broker uses the credential chain of its
[backend](choosing-a-backend.md#credentials): environment variables, the shared config, SSO,
web identity, and the role of an ECS task or an EC2 instance.

`AwsSecurity` passes a static key pair, with a session token for temporary credentials.

```python title="service.py"
--8<-- "docs/docs_src/localstack/credentials.py"
```

`AwsSecurity` keeps the secret and the token out of its `repr`, so they stay out of logs and
tracebacks.

## Region

`region` names the AWS region. When it is omitted, the backend reads `AWS_REGION`,
`AWS_DEFAULT_REGION` or the profile.
