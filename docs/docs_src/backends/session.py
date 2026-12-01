from aiobotocore.session import AioSession

from faststream_sqs_sns import AiobotocoreSqsBroker

# a named profile of ~/.aws/config, resolved by botocore's own credential chain
broker = AiobotocoreSqsBroker(session=AioSession(profile="billing"))
