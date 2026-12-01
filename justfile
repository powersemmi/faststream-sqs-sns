# LocalStack runs under its own compose project, so it never collides with other stands.
compose := "docker compose -p faststream-sqs-sns"
localstack_port := env("LOCALSTACK_PORT", "4566")
# A test that relies on the machine's AWS environment passes here and fails in CI.
clean_env := "env -u AWS_PROFILE -u AWS_REGION -u AWS_DEFAULT_REGION -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u AWS_SESSION_TOKEN -u AWS_ENDPOINT_URL"

default:
    @just --list

lint:
    uv run ruff check
    uv run ruff format --check
    uv run mypy
    uv run codespell
    {{ clean_env }} uv run pytest --collect-only -q -m "" -p tests.unused_fixtures

# the workflows: actionlint (with shellcheck over the `run:` scripts) and zizmor
lint-workflows:
    uv run actionlint
    uv run zizmor .github

fmt:
    uv run ruff format
    uv run ruff check --fix

test *args:
    {{ clean_env }} uv run pytest {{ args }}

localstack-up:
    {{ compose }} up -d --wait localstack

localstack-down:
    {{ compose }} down

test-aws *args:
    {{ clean_env }} LOCALSTACK_ENDPOINT=http://localhost:{{ localstack_port }} uv run pytest -m aws {{ args }}

check: lint test
