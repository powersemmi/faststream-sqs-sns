import pytest
from faststream.security import BaseSecurity, SASLPlaintext

from faststream_sqs_sns._transport import AwsCredentials
from faststream_sqs_sns.security import AwsSecurity, parse_security


def test_parse_none() -> None:
    assert parse_security(None) is None


def test_parse_aws_security() -> None:
    security = AwsSecurity("AKIA", "secret", "token")

    assert parse_security(security) == AwsCredentials("AKIA", "secret", "token")


def test_session_token_is_optional() -> None:
    assert parse_security(AwsSecurity("AKIA", "secret")) == AwsCredentials(
        "AKIA", "secret"
    )


@pytest.mark.parametrize(
    "other",
    (BaseSecurity(), SASLPlaintext("user", "password")),
)
def test_parse_other_security_names_aws_security(other: BaseSecurity) -> None:
    with pytest.raises(NotImplementedError, match="AwsSecurity"):
        parse_security(other)


def test_ssl_is_on() -> None:
    assert AwsSecurity("AKIA", "secret").use_ssl is True


def test_asyncapi_requirement_and_schema() -> None:
    security = AwsSecurity("AKIA", "secret")

    assert security.get_requirement() == [{"aws": []}]
    assert security.get_schema() == {
        "aws": {
            "type": "userPassword",
            "description": "AWS access key pair, requests signed with Signature Version 4",
        }
    }


def test_repr_hides_secrets() -> None:
    text = repr(AwsSecurity("AKIAEXAMPLE", "very-secret", "very-token"))

    assert "AKIAEXAMPLE" in text
    assert "very-secret" not in text
    assert "very-token" not in text
