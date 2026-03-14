from aws_cdk import CfnOutput, Stack, aws_sns as sns
from constructs import Construct


class CdkStack(Stack):

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        for name in ("topic1", "topic2", "topic3"):
            topic = sns.Topic(self, name, topic_name=name)
            CfnOutput(self, f"{name}-Arn", value=topic.topic_arn, export_name=f"{name}-Arn")
