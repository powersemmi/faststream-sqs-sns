# Contributing

Thank you for your interest in `faststream-sqs-sns`. Issues and pull requests are welcome.

## Set up

You need [uv](https://docs.astral.sh/uv/) and [just](https://just.systems/). Python 3.10 to 3.14 is supported.

```bash
git clone https://github.com/powersemmi/faststream-sqs-sns
cd faststream-sqs-sns
uv sync
```

Install the git hooks (ruff, mypy, codespell, actionlint, zizmor, commit message check):

```bash
uvx pre-commit install --install-hooks
uvx pre-commit install --hook-type commit-msg
```

## Lint and type checks

```bash
just lint             # ruff check, ruff format --check, mypy (strict), unused test fixtures
just lint-workflows   # actionlint and zizmor over .github
just fmt              # apply ruff formatting and safe fixes
```

## Tests

The in-process suite needs no external services:

```bash
just test
```

Live tests run against LocalStack in Docker, under its own compose project `faststream-sqs-sns`:

```bash
just localstack-up
just test-aws
just localstack-down
```

Run every local gate with a clean AWS environment. The `just` recipes already do it. A test that
silently relies on your AWS profile, region or credentials passes on your machine and fails in CI.
When you call the tools by hand, strip the variables the same way:

```bash
env -u AWS_PROFILE -u AWS_REGION -u AWS_DEFAULT_REGION -u AWS_ACCESS_KEY_ID \
  -u AWS_SECRET_ACCESS_KEY -u AWS_SESSION_TOKEN -u AWS_ENDPOINT_URL uv run pytest
```

Every Python example of the documentation is a file under `docs/docs_src` that a test under
`tests/docs` runs. A page includes the file; the README and the docstrings copy an excerpt of
it verbatim, and `tests/docs/test_examples_are_tested.py` checks that they still match.

`just check` runs lint and the in-process suite. A change that touches the transport should also pass `just test-aws`.

## Commits and pull requests

Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/), for example `fix: nack a message when the handler is cancelled` or `feat: support FIFO queues`.

Keep one logical change per pull request. Add tests for new behaviour, update the documentation when behaviour changes, and fill in the pull request template.
