import asyncio
import logging
import os
import random
import time

import ovirtsdk4.types as types
from ovirtsdk4.types import Event, LogSeverity

from ovirt_autoscaling import config

logger = logging.getLogger(__name__)

# Maximum allowed for custom_id in oVirt (signed 32-bit integer)
_MAX_CUSTOM_ID = 2_147_483_647


class Notifier:
    """
    Notifier for sending custom events to oVirt Engine's Events window.

    Events are sent through the shared OVirtClient connection, fire-and-forget.
    Messages with a throttle_key are sent at most once per NOTIFICATION_THROTTLE_SECONDS,
    so a condition that persists (limit reached, all instances busy) is reported once
    instead of every controller cycle.
    """

    def __init__(self, ovirt, origin: str = None):
        """
        Args:
            ovirt: OVirtClient used to send the events.
            origin: optional identifier of event source (defaults to hostname).
        """
        self._ovirt = ovirt
        self.origin = origin or os.uname().nodename
        self._tasks: set[asyncio.Task] = set()
        self._last_sent: dict[str, float] = {}

    def _generate_custom_id(self) -> int:
        """Generate a valid custom_id within signed 32-bit range."""
        return random.randint(1, _MAX_CUSTOM_ID)

    def _throttled(self, throttle_key: str | None) -> bool:
        if not throttle_key:
            return False
        now = time.monotonic()
        last = self._last_sent.get(throttle_key)
        if last is not None and now - last < config.NOTIFICATION_THROTTLE_SECONDS:
            return True
        self._last_sent[throttle_key] = now
        return False

    def reset(self, throttle_key: str):
        """Allow the next message with this key to be sent immediately (condition resolved)"""
        self._last_sent.pop(throttle_key, None)

    async def _send(self, event: Event):
        try:
            added = await self._ovirt.add_event(event)
            logger.info(f"[notifier] Event sent: id={added.id}, severity={event.severity}, desc='{event.description}'")
        except Exception as exc:
            logger.error(f"[notifier] Failed to send event: {exc}, desc='{event.description}'")

    def send(
        self,
        description: str,
        severity: LogSeverity = LogSeverity.NORMAL,
        vm_id: str | None = None,
        throttle_key: str | None = None
    ) -> None:
        """Schedule the event; must be called from the running event loop."""
        if self._throttled(throttle_key):
            logger.debug(f"[notifier] Throttled: '{description}'")
            return

        event = Event(
            description=description,
            severity=severity,
            origin=self.origin,
            custom_id=self._generate_custom_id()
        )
        if vm_id:
            event.vm = types.Vm(id=str(vm_id))

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            logger.warning(f"[notifier] No running event loop, event dropped: '{description}'")
            return

        task = loop.create_task(self._send(event))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def send_info(self, description: str, **kwargs) -> None:
        self.send(description, LogSeverity.NORMAL, **kwargs)

    def send_warning(self, description: str, **kwargs) -> None:
        self.send(description, LogSeverity.WARNING, **kwargs)

    def send_error(self, description: str, **kwargs) -> None:
        self.send(description, LogSeverity.ERROR, **kwargs)

    async def drain(self, timeout: float = 5):
        """Wait (briefly) for events still being sent, e.g. on shutdown"""
        if self._tasks:
            await asyncio.wait(list(self._tasks), timeout=timeout)
