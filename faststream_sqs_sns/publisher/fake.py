from typing import TYPE_CHECKING, Union

from faststream._internal.endpoint.publisher.fake import FakePublisher

from faststream_sqs_sns.response import SqsPublishCommand

if TYPE_CHECKING:
    from faststream._internal.producer import ProducerProto
    from faststream.response.response import PublishCommand


class SqsFakePublisher(FakePublisher):
    """Publishes a handler's reply to the queue or topic its message named in ``reply_to``."""

    __slots__ = ("reply_to",)

    def __init__(
        self,
        producer: "ProducerProto[SqsPublishCommand]",
        reply_to: str,
    ) -> None:
        super().__init__(producer=producer)
        self.reply_to = reply_to

    def patch_command(
        self,
        cmd: Union["PublishCommand", "SqsPublishCommand"],
    ) -> "SqsPublishCommand":
        cmd = super().patch_command(cmd)
        real_cmd = SqsPublishCommand.from_cmd(cmd)
        # a queue name, a queue URL or a topic ARN
        real_cmd.set_target(self.reply_to)
        return real_cmd
