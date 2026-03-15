from aws_cdk import CfnOutput, Stack, aws_sns as sns, aws_sqs as sqs
from aws_cdk import aws_sns_subscriptions as subscriptions
from constructs import Construct


class CdkStack(Stack):

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        topic1 = sns.Topic(self, "topic1", topic_name="topic1")
        topic2 = sns.Topic(self, "topic2", topic_name="topic2")
        topic3 = sns.Topic(self, "topic3", topic_name="topic3")

        for name, topic in [("topic1", topic1), ("topic2", topic2), ("topic3", topic3)]:
            CfnOutput(self, f"{name}-Arn", value=topic.topic_arn, export_name=f"{name}-Arn")

        queue_a_topic1 = sqs.Queue(self, "queue-a-topic-1", queue_name="queue-a-topic-1")
        queue_a_topic2 = sqs.Queue(self, "queue-a-topic-2", queue_name="queue-a-topic-2")
        queue_b_topic2 = sqs.Queue(self, "queue-b-topic-2", queue_name="queue-b-topic-2")

        topic1.add_subscription(subscriptions.SqsSubscription(queue_a_topic1))
        topic2.add_subscription(subscriptions.SqsSubscription(queue_a_topic2))
        topic2.add_subscription(subscriptions.SqsSubscription(queue_b_topic2))

        for name, queue in [
            ("queue-a-topic-1", queue_a_topic1),
            ("queue-a-topic-2", queue_a_topic2),
            ("queue-b-topic-2", queue_b_topic2),
        ]:
            CfnOutput(self, f"{name}-Url", value=queue.queue_url, export_name=f"{name}-Url")
