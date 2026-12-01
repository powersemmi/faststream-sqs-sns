from faststream_sqs_sns import CapoSqsBroker

REGION = "us-east-1"


class SpecBroker(CapoSqsBroker):
    """The broker of the AsyncAPI tests.

    The region is fixed so that no document depends on the machine's AWS configuration.
    """

    def __init__(self, **kwargs: object) -> None:
        kwargs.setdefault("region", REGION)
        super().__init__(**kwargs)  # type: ignore[arg-type]
