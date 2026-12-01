from faststream.specification import Tag

from faststream_sqs_sns import AwsSecurity
from tests.asyncapi.base.v3_0_0 import get_3_0_0_schema
from tests.asyncapi.sqs.broker import SpecBroker


def test_base() -> None:
    broker = SpecBroker(
        description="Test description",
        tags=(Tag(name="some-tag", description="experimental"),),
    )
    schema = get_3_0_0_schema(broker)

    assert schema == {
        "info": {"title": "FastStream", "version": "0.1.0"},
        "asyncapi": "3.0.0",
        "defaultContentType": "application/json",
        "servers": {
            "development": {
                "host": "sqs.us-east-1.amazonaws.com",
                "pathname": "",
                "protocol": "sqs",
                "description": "Test description",
                "tags": [{"name": "some-tag", "description": "experimental"}],
            }
        },
        "channels": {},
        "operations": {},
        "components": {"messages": {}, "schemas": {}},
    }, schema


def test_endpoint_url_is_the_server_host() -> None:
    broker = SpecBroker(endpoint_url="http://localhost:4566")

    schema = get_3_0_0_schema(broker)

    assert schema["servers"]["development"]["host"] == "localhost:4566"


def test_custom() -> None:
    broker = SpecBroker(
        specification_url="https://sqs.example.com",
        protocol="custom",
        protocol_version="2",
    )

    schema = get_3_0_0_schema(broker)

    assert schema["servers"] == {
        "development": {
            "host": "sqs.example.com",
            "pathname": "",
            "protocol": "custom",
            "protocolVersion": "2",
        }
    }, schema


def test_security() -> None:
    broker = SpecBroker(security=AwsSecurity("key", "secret"))

    schema = get_3_0_0_schema(broker)

    assert schema["servers"]["development"]["security"] == [
        {"$ref": "#/components/securitySchemes/aws"}
    ]
    assert schema["components"]["securitySchemes"] == {
        "aws": {
            "type": "userPassword",
            "description": "AWS access key pair, requests signed with Signature Version 4",
        }
    }
