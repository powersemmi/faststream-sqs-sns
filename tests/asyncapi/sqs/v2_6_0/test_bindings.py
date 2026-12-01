from typing import Any

from tests.asyncapi.base.v2_6_0 import get_2_6_0_schema
from tests.asyncapi.sqs.bindings_cases import BindingCases


class TestBindings(BindingCases):
    def get_schema(self, broker: Any) -> Any:
        return get_2_6_0_schema(broker)

    def address(self, schema: Any, channel: str) -> str | None:
        # 2.6.0 has no address field: the channel key is the name of the destination
        return str(channel.rsplit(":", 1)[0])

    def operation_bindings(self, schema: Any, channel: str) -> Any:
        operation = schema["channels"][channel].get("subscribe") or schema["channels"][
            channel
        ].get("publish")
        return operation.get("bindings")
