from typing import Annotated

from faststream._internal.context import Context
from faststream.annotations import ContextRepo, Logger
from faststream.params import NoCast

from faststream_sqs_sns.broker.core import SqsBroker as SB
from faststream_sqs_sns.message import (
    SqsBatchMessage as SBM,
    SqsMessage as SM,
)

__all__ = (
    "ContextRepo",
    "Logger",
    "NoCast",
    "SqsBatchMessage",
    "SqsBroker",
    "SqsMessage",
)

SqsMessage = Annotated[SM, Context("message")]
SqsBatchMessage = Annotated[SBM, Context("message")]
SqsBroker = Annotated[SB, Context("broker")]
