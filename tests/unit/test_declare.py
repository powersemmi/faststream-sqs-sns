from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any

import pytest
from faststream._internal._compat import json_loads
from faststream.exceptions import SetupError

from faststream_sqs_sns import RedrivePolicy, SnsTopic, SqsQueue
from faststream_sqs_sns.declare import (
    Resolver,
    declare_queue,
    declare_topic,
    subscribe_queue,
)
from faststream_sqs_sns.exceptions import SqsServiceError, TopicNotFoundError
from faststream_sqs_sns.testing import InMemoryService, InMemoryTransport

pytestmark = pytest.mark.asyncio

ARN = "arn:aws:sns:us-east-1:000000000000:events"


class Admin(InMemoryTransport):
    """Keeps queue attributes and records the calls that change resources."""

    def __init__(self, topics: Sequence[str] = (), *, deny_list: bool = False) -> None:
        super().__init__(InMemoryService())
        self.attributes: dict[str, dict[str, str]] = {}
        self.calls: list[tuple[Any, ...]] = []
        self.topics = list(topics)
        self.deny_list = deny_list

    async def create_queue(self, name: str, attributes: Mapping[str, str]) -> str:
        self.calls.append(("create_queue", name, dict(attributes)))
        url = await super().create_queue(name, attributes)
        self.attributes.setdefault(url, {}).update(attributes)
        return url

    async def get_queue_attributes(
        self, url: str, names: Sequence[str]
    ) -> dict[str, str]:
        base = await super().get_queue_attributes(url, names)
        return base | self.attributes.get(url, {})

    async def set_queue_attributes(self, url: str, attributes: Mapping[str, str]) -> None:
        self.calls.append(("set_queue_attributes", url, dict(attributes)))
        self.attributes.setdefault(url, {}).update(attributes)

    async def subscribe_queue(self, topic_arn: str, queue_arn: str) -> str:
        self.calls.append(("subscribe", topic_arn, queue_arn))
        return f"{topic_arn}:sub"

    async def get_queue_url(self, name: str, owner_account_id: str | None = None) -> str:
        self.calls.append(("get_queue_url", name, owner_account_id))
        return await super().get_queue_url(name, owner_account_id)

    async def list_topic_arns(self) -> AsyncIterator[str]:
        if self.deny_list:
            msg = "denied"
            raise SqsServiceError(msg, code="AuthorizationError")
        for arn in self.topics:
            yield arn


def statements(admin: Admin, url: str) -> list[dict[str, Any]]:
    policy: dict[str, Any] = json_loads(admin.attributes[url]["Policy"])
    return list(policy["Statement"])


async def test_declare_queue_with_dead_letter_queue() -> None:
    admin = Admin()
    queue = SqsQueue("main", redrive=RedrivePolicy("dlq", max_receive_count=3))

    url = await declare_queue(admin, queue)

    assert url.endswith("/main")
    assert [c[1] for c in admin.calls] == ["dlq", "main"]
    redrive = json_loads(admin.calls[1][2]["RedrivePolicy"])
    assert redrive == {
        "deadLetterTargetArn": "arn:aws:sqs:us-east-1:000000000000:dlq",
        "maxReceiveCount": 3,
    }


@pytest.mark.parametrize(
    ("dlq", "created"),
    (
        ("arn:aws:sqs:us-east-1:000000000000:dlq", ["main"]),
        ("https://sqs.us-east-1.amazonaws.com/000000000000/dlq", ["main"]),
    ),
)
async def test_dead_letter_queue_by_arn_or_url_is_not_created(
    dlq: str, created: list[str]
) -> None:
    admin = Admin()
    await declare_queue(admin, SqsQueue("main", redrive=RedrivePolicy(dlq, 2)))
    assert [c[1] for c in admin.calls if c[0] == "create_queue"] == created


async def test_declare_topic() -> None:
    assert await declare_topic(Admin(), SnsTopic("events")) == ARN


async def test_subscribe_merges_the_policy() -> None:
    admin = Admin()
    queue = SqsQueue("main")
    url = await declare_queue(admin, queue)
    admin.attributes[url]["Policy"] = (
        '{"Version": "2012-10-17", "Statement": {"Sid": "theirs", "Effect": "Allow"}}'
    )

    await subscribe_queue(admin, url, queue, SnsTopic("events"), ARN)
    await subscribe_queue(admin, url, queue, SnsTopic("other"), ARN + "-other")
    writes = len([c for c in admin.calls if c[0] == "set_queue_attributes"])
    await subscribe_queue(admin, url, queue, SnsTopic("events"), ARN)

    assert [s["Sid"] for s in statements(admin, url)] == [
        "theirs",
        "faststream-sns-events",
        "faststream-sns-other",
    ]
    # an identical statement is not written again
    assert len([c for c in admin.calls if c[0] == "set_queue_attributes"]) == writes
    assert [c[1] for c in admin.calls if c[0] == "subscribe"] == [
        ARN,
        ARN + "-other",
        ARN,
    ]


async def test_subscribe_replaces_a_stale_statement_of_the_same_topic() -> None:
    admin = Admin()
    queue = SqsQueue("main")
    url = await declare_queue(admin, queue)
    await subscribe_queue(admin, url, queue, SnsTopic("events"), ARN + "-old")
    await subscribe_queue(admin, url, queue, SnsTopic("events"), ARN)

    (statement,) = statements(admin, url)
    assert statement["Condition"] == {"ArnEquals": {"aws:SourceArn": ARN}}


async def test_fifo_mismatch_is_refused_before_any_call() -> None:
    admin = Admin()
    with pytest.raises(SetupError):
        await subscribe_queue(admin, "url", SqsQueue("q"), SnsTopic("t.fifo"), ARN)
    assert admin.calls == []


async def test_resolver_caches_queue_urls() -> None:
    admin = Admin()
    resolver = Resolver(admin, account_id=None)
    url = await resolver.queue_url(SqsQueue("q"))
    assert await resolver.queue_url(SqsQueue("q")) == url
    assert await resolver.queue_url(SqsQueue(url)) == url
    await resolver.queue_url(SqsQueue("arn:aws:sqs:us-east-1:123456789012:q2"))
    assert [c for c in admin.calls if c[0] == "get_queue_url"] == [
        ("get_queue_url", "q", None),
        ("get_queue_url", "q2", "123456789012"),
    ]


async def test_resolver_topics() -> None:
    by_account = Resolver(Admin(), account_id="111122223333")
    assert (
        await by_account.topic_arn(SnsTopic("t"))
        == "arn:aws:sns:us-east-1:111122223333:t"
    )
    assert await by_account.topic_arn(SnsTopic(ARN)) == ARN

    listed = Resolver(Admin([ARN, ARN + "-x"]), account_id=None)
    assert await listed.topic_arn(SnsTopic("events")) == ARN
    assert await listed.topic_arn(SnsTopic("events")) == ARN
    with pytest.raises(TopicNotFoundError, match="account_id"):
        await listed.topic_arn(SnsTopic("missing"))

    denied = Resolver(Admin(deny_list=True), account_id=None)
    with pytest.raises(TopicNotFoundError, match="AuthorizationError"):
        await denied.topic_arn(SnsTopic("events"))

    declared = Resolver(Admin(), account_id=None)
    assert await declared.topic_arn(SnsTopic("events", declare=True)) == ARN
