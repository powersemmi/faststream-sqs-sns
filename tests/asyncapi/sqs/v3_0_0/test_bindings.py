from typing import Any

from tests.asyncapi.base.v3_0_0 import get_3_0_0_schema
from tests.asyncapi.sqs.bindings_cases import BindingCases


class TestBindings(BindingCases):
    def get_schema(self, broker: Any) -> Any:
        return get_3_0_0_schema(broker)

    def address(self, schema: Any, channel: str) -> str | None:
        address: str | None = schema["channels"][channel]["address"]
        return address

    def operation_bindings(self, schema: Any, channel: str) -> Any:
        (operation,) = (
            op
            for op in schema["operations"].values()
            if op["channel"] == {"$ref": f"#/channels/{channel}"}
        )
        return operation.get("bindings")
