"""
The channels of notifications: a webhook receiver checks the HMAC signature here; SNS / SQS
need LocalStack and AMQP needs RabbitMQ (skipped without them):

    docker run -d --rm -p 4566:4566 localstack/localstack:4
    docker run -d --rm -p 5672:5672 rabbitmq:4
    LOCALSTACK_URL=http://localhost:4566 RABBITMQ_URL=amqp://guest@localhost:5672/ pytest tests/test_notifications.py
"""
import asyncio
import hashlib
import hmac
import json
import os
import uuid
from datetime import datetime, timezone

import pytest
from aiohttp import web

from ovirt_autoscaling import lifecycle
from ovirt_autoscaling.notifications import DeliveryError, Dispatcher, Target, messages
from ovirt_autoscaling.notifications.channels import EVENT_HEADER, SIGNATURE_HEADER, TIMESTAMP_HEADER

LOCALSTACK_URL = os.getenv("LOCALSTACK_URL")
RABBITMQ_URL = os.getenv("RABBITMQ_URL")
NOW = datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc)


def target(**fields) -> Target:
    return Target(id=str(uuid.uuid4()), name=fields.pop("name", "t"), **fields)


# ---------------------------------------------------------------------------
# Messages
# ---------------------------------------------------------------------------

def test_messages_have_the_aws_fields():
    message = messages.lifecycle_action(
        NOW, group_name="web", group_id="g", hook_name="h", metadata=None, transition=lifecycle.LAUNCHING,
        token="tok", instance_id="vm", vm_name="web-1", ips=["10.0.0.5"], tags={}, api_url=None,
        heartbeat_timeout=60, expires_at=NOW, instance_token="it",
    )
    assert message["Time"] == "2026-12-26T12:00:00.000Z" and "NotificationMetadata" not in message
    assert "CompleteUrl" not in message and message["InstanceToken"] == "it"
    assert messages.event_of(message) == lifecycle.LAUNCHING

    warning = messages.termination_warning(NOW, group_name="web", group_id="g", instance_id="vm", vm_name="web-1",
                                           termination_time=NOW, cancelled=True)
    assert warning["detail-type"] == "EC2 Instance Termination Warning Cancelled"
    assert "termination-time" not in warning["detail"] and warning["detail"]["instance-action"] == "none"

    activity = messages.activity(NOW, lifecycle.LAUNCH, group_name="web", group_id="g", activity_id=None,
                                 instance_id="vm", vm_name="web-1", description="d", cause=None,
                                 status=lifecycle.SUCCESSFUL, status_message=None, started_at=NOW, ended_at=NOW)
    assert (activity["Progress"], activity["StatusCode"], activity["StatusMessage"]) == (100, "Successful", "")


# ---------------------------------------------------------------------------
# Webhook
# ---------------------------------------------------------------------------

async def receiver(answers: list[int]):
    """A webhook receiver that answers the statuses in turn (then 200) and keeps the requests"""
    received = []

    async def handle(request):
        received.append((dict(request.headers), await request.read()))
        return web.Response(status=answers.pop(0) if answers else 200)

    app = web.Application()
    app.router.add_post("/hook", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    return runner, f"http://127.0.0.1:{port}/hook", received


def test_webhook_is_signed_and_retried():
    async def scenario():
        runner, url, received = await receiver([500, 503])
        dispatcher = Dispatcher(timeout=5, retries=3, backoff=(0,))
        hook = target(name="hooks", type="webhook", url=url, secret="s3cret")
        delivered = []

        async def on_delivered():
            delivered.append(True)

        try:
            dispatcher.send(hook, messages.test_notification(NOW, target_name="hooks"), on_delivered=on_delivered)
            await dispatcher.drain()
        finally:
            await dispatcher.close()
            await runner.cleanup()

        assert len(received) == 3 and delivered == [True]
        headers, body = received[-1]
        assert headers[EVENT_HEADER] == lifecycle.TEST_NOTIFICATION
        expected = hmac.new(b"s3cret", headers[TIMESTAMP_HEADER].encode() + b"." + body, hashlib.sha256).hexdigest()
        assert headers[SIGNATURE_HEADER] == f"sha256={expected}"
        assert json.loads(body)["NotificationTargetName"] == "hooks"

    asyncio.run(scenario())


def test_webhook_failures_are_reported():
    async def scenario():
        runner, url, received = await receiver([404])
        dispatcher = Dispatcher(timeout=5, retries=0)
        try:
            with pytest.raises(DeliveryError, match="HTTP 404"):
                await dispatcher.deliver(target(type="webhook", url=url), {"Event": "x"})
            await dispatcher.deliver(target(type="webhook", url=url), {"Event": "x"})  # unsigned without secret
            assert SIGNATURE_HEADER not in received[-1][0]
            with pytest.raises(DeliveryError):
                await dispatcher.deliver(target(type="webhook", url="http://127.0.0.1:9/none"), {"Event": "x"})
            # given up after the retries, nothing raised to the caller
            dispatcher.retries, dispatcher.backoff = 1, (0,)
            dispatcher.send(target(type="webhook", url="http://127.0.0.1:9/none"), {"Event": "x"})
            await dispatcher.drain()
        finally:
            await dispatcher.close()
            await runner.cleanup()

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# SNS / SQS (LocalStack), AMQP (RabbitMQ)
# ---------------------------------------------------------------------------

def aws(**fields) -> Target:
    return target(region="us-east-1", endpoint_url=LOCALSTACK_URL, access_key_id="test", secret="test", **fields)


def aws_client(service):
    from aiobotocore.session import get_session

    return get_session().create_client(service, region_name="us-east-1", endpoint_url=LOCALSTACK_URL,
                                       aws_access_key_id="test", aws_secret_access_key="test")


@pytest.mark.skipif(not LOCALSTACK_URL, reason="LOCALSTACK_URL is not set")
def test_sqs_and_sns_with_localstack():
    async def scenario():
        name = f"asg-{uuid.uuid4().hex[:8]}"
        async with aws_client("sqs") as sqs, aws_client("sns") as sns:
            queue = (await sqs.create_queue(QueueName=name))["QueueUrl"]
            arn = (await sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["QueueArn"]))["Attributes"]["QueueArn"]
            topic = (await sns.create_topic(Name=name))["TopicArn"]
            await sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn,
                                Attributes={"RawMessageDelivery": "true"})

            dispatcher = Dispatcher(timeout=10, retries=0)
            message = messages.test_notification(NOW, group_name="web", group_id="g")
            await dispatcher.deliver(aws(type="sqs", url=queue), message, group="web")
            await dispatcher.deliver(aws(type="sns", topic_arn=topic), message, group="web")
            with pytest.raises(DeliveryError):
                await dispatcher.deliver(aws(type="sns", topic_arn=topic + "-missing"), message)
            await dispatcher.close()

            bodies = []
            for _ in range(10):
                answer = await sqs.receive_message(QueueUrl=queue, MaxNumberOfMessages=10, WaitTimeSeconds=1,
                                                   MessageAttributeNames=["All"])
                for item in answer.get("Messages", []):
                    bodies.append((json.loads(item["Body"]), item.get("MessageAttributes", {})))
                if len(bodies) >= 2:
                    break
            assert [body["Event"] for body, _ in bodies] == [lifecycle.TEST_NOTIFICATION] * 2
            assert bodies[0][1]["Event"]["StringValue"] == lifecycle.TEST_NOTIFICATION

    asyncio.run(scenario())


@pytest.mark.skipif(not RABBITMQ_URL, reason="RABBITMQ_URL is not set")
def test_amqp_with_rabbitmq():
    async def scenario():
        import aio_pika
        from yarl import URL

        url = URL(RABBITMQ_URL)
        password = url.password or "guest"
        queue_name = f"asg-{uuid.uuid4().hex[:8]}"
        connection = await aio_pika.connect(str(url.with_password(password)))
        async with connection:
            channel = await connection.channel()
            queue = await channel.declare_queue(queue_name, exclusive=True)  # RabbitMQ 4: no transient shared ones
            dispatcher = Dispatcher(timeout=10, retries=0)
            bare = str(url.with_password(None))
            await dispatcher.deliver(target(type="amqp", url=bare, secret=password, routing_key=queue_name),
                                     messages.test_notification(NOW))
            with pytest.raises(DeliveryError):  # no queue: not routable
                await dispatcher.deliver(target(type="amqp", url=bare, secret=password, routing_key="nowhere-x"),
                                         messages.test_notification(NOW))
            with pytest.raises(DeliveryError):  # wrong password
                await dispatcher.deliver(target(type="amqp", url=bare, secret="wrong", routing_key=queue_name),
                                         messages.test_notification(NOW))
            await dispatcher.close()

            message = await queue.get(timeout=5)
            await message.ack()
            assert message.headers["event"] == lifecycle.TEST_NOTIFICATION
            assert json.loads(message.body)["Event"] == lifecycle.TEST_NOTIFICATION

    asyncio.run(scenario())
