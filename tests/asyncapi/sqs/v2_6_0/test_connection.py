from faststream.specification import Tag

from faststream_sqs_sns import AwsSecurity
from tests.asyncapi.base.v2_6_0 import get_2_6_0_schema
from tests.asyncapi.sqs.broker import SpecBroker


def test_base() -> None:
    broker = SpecBroker(
        description="Test description",
        tags=(Tag(name="some-tag", description="experimental"),),
    )
    schema = get_2_6_0_schema(broker)

    assert schema == {
        "asyncapi": "2.6.0",
        "channels": {},
        "components": {"messages": {}, "schemas": {}},
        "defaultContentType": "application/json",
        "info": {"title": "FastStream", "version": "0.1.0"},
        "servers": {
            "development": {
                "description": "Test description",
                "protocol": "sqs",
                "tags": [{"description": "experimental", "name": "some-tag"}],
                "url": "https://sqs.us-east-1.amazonaws.com",
            }
        },
    }, schema


def test_endpoint_url_is_the_server_url() -> None:
    broker = SpecBroker(endpoint_url="http://localhost:4566")

    schema = get_2_6_0_schema(broker)

    assert schema["servers"]["development"]["url"] == "http://localhost:4566"


def test_custom() -> None:
    broker = SpecBroker(
        specification_url="https://sqs.example.com",
        protocol="custom",
        protocol_version="2",
    )

    schema = get_2_6_0_schema(broker)

    assert schema["servers"] == {
        "development": {
            "protocol": "custom",
            "protocolVersion": "2",
            "url": "https://sqs.example.com",
        }
    }, schema


def test_security() -> None:
    broker = SpecBroker(security=AwsSecurity("key", "secret"))

    schema = get_2_6_0_schema(broker)

    assert schema["servers"]["development"]["security"] == [{"aws": []}]
    assert schema["components"]["securitySchemes"] == {
        "aws": {
            "type": "userPassword",
            "description": "AWS access key pair, requests signed with Signature Version 4",
        }
    }
