from faststream_sqs_sns import AwsSecurity, CapoSqsBroker


def default_chain() -> CapoSqsBroker:
    # environment, shared config, web identity, SSO, container or instance role
    return CapoSqsBroker(region="eu-west-1")


def from_keys(
    access_key_id: str, secret_access_key: str, session_token: str | None = None
) -> CapoSqsBroker:
    security = AwsSecurity(access_key_id, secret_access_key, session_token)
    return CapoSqsBroker(region="eu-west-1", security=security)
