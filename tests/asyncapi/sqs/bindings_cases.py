from typing import Any

from faststream_sqs_sns import FilterPolicy, RedrivePolicy, SnsTopic, SqsQueue, SqsRouter
from tests.asyncapi.sqs.broker import SpecBroker


class BindingCases:
    """The SQS channel binding, shared by both AsyncAPI versions.

    A version supplies `get_schema` and how its document names the address of a channel and
    the binding of an operation; the channel binding itself has the same place in both.
    """

    def get_schema(self, broker: Any) -> Any:
        raise NotImplementedError

    def address(self, schema: Any, channel: str) -> str | None:
        raise NotImplementedError

    def operation_bindings(self, schema: Any, channel: str) -> Any:
        raise NotImplementedError

    def test_subscriber_binding_carries_the_queue(self) -> None:
        broker = SpecBroker()

        @broker.subscriber(SqsQueue("orders", visibility_timeout=45, wait_time=10))
        async def handle(body: str) -> None: ...

        schema = self.get_schema(broker)

        assert schema["channels"]["orders:Handle"]["bindings"] == {
            "sqs": {
                "queue": {
                    "name": "orders",
                    "fifoQueue": False,
                    "visibilityTimeout": 45,
                    "receiveMessageWaitTime": 10,
                },
                "bindingVersion": "0.3.0",
            }
        }
        assert self.address(schema, "orders:Handle") == "orders"

    def test_unset_visibility_timeout_is_left_out(self) -> None:
        broker = SpecBroker()

        @broker.subscriber("orders")
        async def handle(body: str) -> None: ...

        queue = self.get_schema(broker)["channels"]["orders:Handle"]["bindings"]["sqs"][
            "queue"
        ]

        assert queue == {
            "name": "orders",
            "fifoQueue": False,
            "receiveMessageWaitTime": 20,
        }

    def test_fifo_queue(self) -> None:
        broker = SpecBroker()

        @broker.subscriber("orders.fifo")
        async def handle(body: str) -> None: ...

        queue = self.get_schema(broker)["channels"]["orders.fifo:Handle"]["bindings"][
            "sqs"
        ]["queue"]

        assert queue["name"] == "orders.fifo"
        assert queue["fifoQueue"] is True

    def test_redrive_policy_names_the_dead_letter_queue(self) -> None:
        broker = SpecBroker()
        queue = SqsQueue("orders", redrive=RedrivePolicy("orders-dlq", 5))

        @broker.subscriber(queue)
        async def handle(body: str) -> None: ...

        binding = self.get_schema(broker)["channels"]["orders:Handle"]["bindings"]["sqs"][
            "queue"
        ]

        assert binding["redrivePolicy"] == {
            "deadLetterQueue": {"name": "orders-dlq"},
            "maxReceiveCount": 5,
        }

    def test_redrive_policy_with_a_queue_schema_uses_its_bare_name(self) -> None:
        broker = SpecBroker()
        dead = SqsQueue("https://sqs.us-east-1.amazonaws.com/123456789012/orders-dlq")
        queue = SqsQueue("orders", redrive=RedrivePolicy(dead, 3))

        @broker.subscriber(queue)
        async def handle(body: str) -> None: ...

        binding = self.get_schema(broker)["channels"]["orders:Handle"]["bindings"]["sqs"][
            "queue"
        ]

        assert binding["redrivePolicy"] == {
            "deadLetterQueue": {"name": "orders-dlq"},
            "maxReceiveCount": 3,
        }

    def test_url_queue_is_addressed_by_its_bare_name(self) -> None:
        broker = SpecBroker()
        url = "https://sqs.us-east-1.amazonaws.com/123456789012/orders"

        @broker.subscriber(url)
        async def handle(body: str) -> None: ...

        schema = self.get_schema(broker)

        assert self.address(schema, "orders:Handle") == "orders"
        assert (
            schema["channels"]["orders:Handle"]["bindings"]["sqs"]["queue"]["name"]
            == "orders"
        )

    def test_router_prefix_is_part_of_the_queue_name(self) -> None:
        broker = SpecBroker()
        router = SqsRouter(prefix="app-")

        @router.subscriber("orders")
        async def handle(body: str) -> None: ...

        router.publisher("events")
        broker.include_router(router)

        schema = self.get_schema(broker)

        assert self.address(schema, "app-orders:Handle") == "app-orders"
        assert (
            schema["channels"]["app-orders:Handle"]["bindings"]["sqs"]["queue"]["name"]
            == "app-orders"
        )
        assert (
            schema["channels"]["app-events:Publisher"]["bindings"]["sqs"]["queue"]["name"]
            == "app-events"
        )

    def test_queue_publisher_has_the_same_channel_binding(self) -> None:
        broker = SpecBroker()
        broker.publisher(SqsQueue("orders", visibility_timeout=45))

        schema = self.get_schema(broker)

        assert schema["channels"]["orders:Publisher"]["bindings"] == {
            "sqs": {
                "queue": {
                    "name": "orders",
                    "fifoQueue": False,
                    "visibilityTimeout": 45,
                    "receiveMessageWaitTime": 20,
                },
                "bindingVersion": "0.3.0",
            }
        }
        assert self.address(schema, "orders:Publisher") == "orders"

    def test_queue_publisher_has_an_operation_binding(self) -> None:
        broker = SpecBroker()
        broker.publisher("orders")

        bindings = self.operation_bindings(self.get_schema(broker), "orders:Publisher")

        assert bindings == {"sqs": {"bindingVersion": "0.3.0"}}

    def test_topic_publisher_has_no_binding(self) -> None:
        broker = SpecBroker()
        broker.publisher(SnsTopic("events"))

        schema = self.get_schema(broker)
        channel = schema["channels"]["events:Publisher"]

        assert "bindings" not in channel
        assert self.operation_bindings(schema, "events:Publisher") is None
        assert self.address(schema, "events:Publisher") == "events"
        assert channel["description"] == "SNS topic events"

    def test_topic_arn_publisher_is_addressed_by_the_topic_name(self) -> None:
        broker = SpecBroker()
        broker.publisher(SnsTopic("arn:aws:sns:us-east-1:123456789012:events"))

        schema = self.get_schema(broker)

        assert self.address(schema, "events:Publisher") == "events"
        assert schema["channels"]["events:Publisher"]["description"] == (
            "SNS topic events"
        )

    def test_topic_publisher_keeps_a_user_description(self) -> None:
        broker = SpecBroker()
        broker.publisher(SnsTopic("events"), description="Business events")

        channel = self.get_schema(broker)["channels"]["events:Publisher"]

        assert channel["description"] == "Business events"

    def test_subscriber_names_its_topic_in_the_description(self) -> None:
        broker = SpecBroker()

        @broker.subscriber("orders", topic="events")
        async def handle(body: str) -> None: ...

        channel = self.get_schema(broker)["channels"]["orders:Handle"]

        assert (
            channel["description"]
            == "Reads queue `orders`, subscribed to SNS topic `events`."
        )

    def test_subscriber_names_its_filter_policy_in_the_description(self) -> None:
        broker = SpecBroker()

        @broker.subscriber("orders", topic="events", filter_policy={"kind": ["order"]})
        async def handle(body: str) -> None: ...

        @broker.subscriber(
            "totals",
            topic="events",
            filter_policy=FilterPolicy(
                {"total": [{"numeric": [">", 100]}]}, scope="MessageBody"
            ),
        )
        async def totals(body: str) -> None: ...

        channels = self.get_schema(broker)["channels"]

        assert channels["orders:Handle"]["description"] == (
            "Reads queue `orders`, subscribed to SNS topic `events` with the filter "
            'policy `{"kind":["order"]}` on message attributes.'
        )
        assert channels["totals:Totals"]["description"] == (
            "Reads queue `totals`, subscribed to SNS topic `events` with the filter "
            'policy `{"total":[{"numeric":[">",100]}]}` on the message body.'
        )

    def test_subscriber_topic_arn_is_named_by_its_topic_name(self) -> None:
        broker = SpecBroker()

        @broker.subscriber(
            "orders", topic=SnsTopic("arn:aws:sns:us-east-1:123456789012:events")
        )
        async def handle(body: str) -> None: ...

        channel = self.get_schema(broker)["channels"]["orders:Handle"]

        assert (
            channel["description"]
            == "Reads queue `orders`, subscribed to SNS topic `events`."
        )

    def test_subscriber_keeps_a_user_description(self) -> None:
        broker = SpecBroker()

        @broker.subscriber("orders", topic="events", description="Order intake")
        async def handle(body: str) -> None: ...

        channel = self.get_schema(broker)["channels"]["orders:Handle"]

        assert channel["description"] == "Order intake"

    def test_subscriber_without_a_topic_has_no_generated_description(self) -> None:
        broker = SpecBroker()

        @broker.subscriber("orders")
        async def handle(body: str) -> None: ...

        channel = self.get_schema(broker)["channels"]["orders:Handle"]

        assert "description" not in channel

    def test_router_prefix_applies_to_the_topic_name(self) -> None:
        broker = SpecBroker()
        router = SqsRouter(prefix="app-")

        @router.subscriber("orders", topic="events")
        async def handle(body: str) -> None: ...

        broker.include_router(router)

        channel = self.get_schema(broker)["channels"]["app-orders:Handle"]

        assert channel["description"] == (
            "Reads queue `app-orders`, subscribed to SNS topic `app-events`."
        )
