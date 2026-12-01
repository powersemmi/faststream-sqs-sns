from faststream import AsyncAPI

from docs.docs_src.asyncapi.service import broker


def test_schema_names_queue_and_topic() -> None:
    schema = AsyncAPI(broker).to_specification().to_jsonable()

    channels = " ".join(schema["channels"])
    assert "orders-billing" in channels
    assert "shipments" in channels
    assert "events" in channels


def test_schema_has_the_sqs_binding_of_the_queue() -> None:
    schema = AsyncAPI(broker).to_specification().to_jsonable()

    queue = schema["channels"]["orders-billing:Bill"]["bindings"]["sqs"]["queue"]
    assert queue["visibilityTimeout"] == 60
    assert queue["redrivePolicy"]["maxReceiveCount"] == 5
