from faststream_sqs_sns import SqsBroker, SqsPublisher, SqsRoute, SqsRouter
from tests.brokers.base.option_surface import (
    assert_every_level_takes_the_options_the_broker_takes,
)


def test_every_level_takes_the_options_the_broker_takes() -> None:
    assert_every_level_takes_the_options_the_broker_takes(
        SqsBroker,
        SqsRouter,
        SqsRoute,
        SqsPublisher,
    )
