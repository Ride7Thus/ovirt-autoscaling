"""
Delivery of one message to one target. Every channel raises DeliveryError when the message was
not accepted.

- webhook: POST of the JSON message. Headers: X-Autoscaling-Event, X-Autoscaling-Timestamp
  (Unix seconds) and, with a secret, X-Autoscaling-Signature: sha256=<hex HMAC-SHA256 of
  "<timestamp>.<body>" with the secret>. A 2xx answer is a delivery.
- sns: Publish to topic_arn; sqs: SendMessage to the queue url (a .fifo queue gets the group
  as MessageGroupId). The event is the message attribute "Event". Credentials: access_key_id
  and the secret, or the default chain of botocore; endpoint_url for LocalStack and the like.
- amqp: publish to exchange ('' is the default exchange) with routing_key, persistent, with
  publisher confirms and mandatory (an unroutable message is not delivered). The password is
  the secret, the URL has none. Header "event".
"""
import hashlib
import hmac
import ssl
import time
from dataclasses import dataclass

from ovirt_autoscaling import __version__

EVENT_HEADER = "X-Autoscaling-Event"
TIMESTAMP_HEADER = "X-Autoscaling-Timestamp"
SIGNATURE_HEADER = "X-Autoscaling-Signature"
TYPES = ("webhook", "sns", "sqs", "amqp")


class DeliveryError(Exception):
    pass


@dataclass(frozen=True)
class Target:
    """A plain copy of a notification_target row (no ORM objects across sessions)"""
    id: str
    name: str
    type: str
    url: str | None = None
    topic_arn: str | None = None
    region: str | None = None
    endpoint_url: str | None = None
    access_key_id: str | None = None
    exchange: str | None = None
    routing_key: str | None = None
    verify_tls: bool = True
    ca_file: str | None = None
    secret: str | None = None

    @classmethod
    def of(cls, row) -> "Target":
        return cls(**{name: getattr(row, name) for name in cls.__dataclass_fields__ if name != "id"},
                   id=str(row.id))


def signature(secret: str, timestamp: str, body: bytes) -> str:
    digest = hmac.new(secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def _secret(target: Target) -> str | None:
    """The secret in the clear (the stored value is encrypted, see secret_box.py)"""
    from ovirt_autoscaling.secret_box import SecretKeyError, reveal

    try:
        return reveal(target.secret)
    except SecretKeyError as e:
        raise DeliveryError(str(e)) from None


def _ssl_context(target: Target):
    if not target.verify_tls:
        return False
    if target.ca_file:
        return ssl.create_default_context(cafile=target.ca_file)
    return None  # the system CAs


async def webhook(session, target: Target, body: bytes, event: str, timeout: float) -> None:
    import aiohttp

    timestamp = str(int(time.time()))
    headers = {
        "Content-Type": "application/json",
        "User-Agent": f"ovirt-autoscaling/{__version__}",
        EVENT_HEADER: event,
        TIMESTAMP_HEADER: timestamp,
    }
    secret = _secret(target)
    if secret:
        headers[SIGNATURE_HEADER] = signature(secret, timestamp, body)
    try:
        async with session.post(target.url, data=body, headers=headers, ssl=_ssl_context(target),
                                timeout=aiohttp.ClientTimeout(total=timeout)) as resp:
            if not 200 <= resp.status < 300:
                raise DeliveryError(f"HTTP {resp.status}")
    except DeliveryError:
        raise
    except Exception as e:
        raise DeliveryError(f"{type(e).__name__}: {e}") from e


def _aws_client(target: Target, service: str, timeout: float):
    from aiobotocore.config import AioConfig
    from aiobotocore.session import get_session

    verify = (target.ca_file or None) if target.verify_tls else False
    return get_session().create_client(
        service,
        region_name=target.region,
        endpoint_url=target.endpoint_url or None,
        aws_access_key_id=target.access_key_id or None,
        aws_secret_access_key=_secret(target) or None,
        verify=verify,
        config=AioConfig(connect_timeout=timeout, read_timeout=timeout, retries={"max_attempts": 1}),
    )


async def sns(target: Target, body: bytes, event: str, timeout: float) -> None:
    try:
        async with _aws_client(target, "sns", timeout) as client:
            await client.publish(
                TopicArn=target.topic_arn, Message=body.decode(),
                MessageAttributes={"Event": {"DataType": "String", "StringValue": event}},
            )
    except Exception as e:
        raise DeliveryError(f"{type(e).__name__}: {e}") from e


async def sqs(target: Target, body: bytes, event: str, timeout: float, group: str | None = None,
              dedup_id: str | None = None) -> None:
    extra = {}
    if (target.url or "").endswith(".fifo"):
        extra = {"MessageGroupId": group or "ovirt-autoscaling",
                 "MessageDeduplicationId": dedup_id or hashlib.sha256(body).hexdigest()}
    try:
        async with _aws_client(target, "sqs", timeout) as client:
            await client.send_message(
                QueueUrl=target.url, MessageBody=body.decode(),
                MessageAttributes={"Event": {"DataType": "String", "StringValue": event}}, **extra,
            )
    except Exception as e:
        raise DeliveryError(f"{type(e).__name__}: {e}") from e


async def amqp(target: Target, body: bytes, event: str, timeout: float) -> None:
    import aio_pika
    from yarl import URL

    url = URL(target.url)
    secret = _secret(target)
    if secret:
        url = url.with_password(secret)
    kwargs = {}
    if url.scheme == "amqps":
        context = _ssl_context(target)
        if context is False:
            context = ssl.create_default_context()
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        kwargs["ssl_context"] = context or ssl.create_default_context()
    try:
        connection = await aio_pika.connect(str(url), timeout=timeout, **kwargs)
        async with connection:
            channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
            if target.exchange:
                exchange = await channel.get_exchange(target.exchange, ensure=False)
            else:
                exchange = channel.default_exchange
            await exchange.publish(
                aio_pika.Message(body, content_type="application/json", headers={"event": event},
                                 delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
                routing_key=target.routing_key or "",
                mandatory=True,
                timeout=timeout,
            )
    except Exception as e:
        raise DeliveryError(f"{type(e).__name__}: {e}") from e
