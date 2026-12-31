"""
Notifications to the targets of lifecycle hooks and groups: webhooks, SNS, SQS, AMQP.

Dispatcher.send() delivers in the background and retries [NOTIFICATIONS] retries times with a
growing pause; what is still not delivered when the controller stops is lost. A lifecycle
action whose message was lost is resent by the next active controller (notified_at), and its
heartbeat timeout applies anyway.
"""
import asyncio
import json
import logging
from typing import Awaitable, Callable

from ovirt_autoscaling import config, telemetry
from ovirt_autoscaling.notifications import channels
from ovirt_autoscaling.notifications.channels import DeliveryError, Target
from ovirt_autoscaling.notifications.messages import event_of

logger = logging.getLogger(__name__)

__all__ = ["DeliveryError", "Dispatcher", "Target"]

BACKOFF = (2, 10, 30, 60, 120)


class Dispatcher:
    def __init__(self, timeout: float | None = None, retries: int | None = None, backoff=BACKOFF):
        self.timeout = config.NOTIFICATIONS_TIMEOUT if timeout is None else timeout
        self.retries = config.NOTIFICATIONS_RETRIES if retries is None else retries
        self.backoff = backoff
        self._session = None
        self._tasks: set[asyncio.Task] = set()

    def _http(self):
        import aiohttp

        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    async def deliver(self, target: Target, message: dict, group: str | None = None) -> None:
        """One attempt; DeliveryError when the target did not accept the message"""
        body = json.dumps(message, separators=(",", ":")).encode()
        event = event_of(message)
        if target.type == "webhook":
            await channels.webhook(self._http(), target, body, event, self.timeout)
        elif target.type == "sns":
            await channels.sns(target, body, event, self.timeout)
        elif target.type == "sqs":
            await channels.sqs(target, body, event, self.timeout, group=group,
                               dedup_id=message.get("RequestId") or message.get("id"))
        elif target.type == "amqp":
            await channels.amqp(target, body, event, self.timeout)
        else:
            raise DeliveryError(f"Unknown target type {target.type}")

    def send(self, target: Target, message: dict, *, group: str | None = None,
             on_delivered: Callable[[], Awaitable] | None = None) -> None:
        """Deliver in the background, with retries; must be called from the running event loop"""
        task = asyncio.get_running_loop().create_task(self._send(target, message, group, on_delivered))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _send(self, target: Target, message: dict, group: str | None, on_delivered) -> None:
        event = event_of(message)

        def count(result: str):
            telemetry.NOTIFICATIONS.inc(target=target.name, type=target.type, result=result)

        for result in telemetry.NOTIFICATION_RESULTS:
            telemetry.NOTIFICATIONS.touch(target=target.name, type=target.type, result=result)
        for attempt in range(self.retries + 1):
            try:
                await self.deliver(target, message, group)
                count(telemetry.DELIVERED)
                logger.info(f"[notify] {event} delivered to {target.type} target {target.name}")
                if on_delivered is not None:
                    try:
                        await on_delivered()
                    except Exception as e:
                        logger.warning(f"[notify] {event} delivered to {target.name}, not recorded: {e}")
                return
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if attempt == self.retries:
                    count(telemetry.NOT_DELIVERED)
                    logger.error(f"[notify] {event} not delivered to {target.name} after {attempt + 1} "
                                 f"attempt(s): {e}")
                    return
                count(telemetry.RETRIED)
                pause = self.backoff[min(attempt, len(self.backoff) - 1)]
                logger.warning(f"[notify] {event} not delivered to {target.name} ({e}), retrying in {pause}s")
                await asyncio.sleep(pause)

    async def drain(self, timeout: float = 5) -> None:
        """Wait (briefly) for messages still being sent, e.g. on shutdown"""
        if self._tasks:
            await asyncio.wait(list(self._tasks), timeout=timeout)

    async def close(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        if self._session is not None:
            await self._session.close()
