"""
The metrics the service exposes about itself (GET /metrics, docs/monitoring.md): counters and
histograms of this process, kept here because the clients of the engine, of the provider and of
the metrics source count too. The gauges of the groups are rendered by the controller.

(The metrics the scaling rules read are in ovirt_autoscaling/metrics.)
"""
import asyncio
import threading
import time
from bisect import bisect_left
from contextlib import contextmanager

from ovirt_autoscaling import lifecycle

PREFIX = "ovirt_autoscaler_"

# Groups an instance is reported under when its own is gone
NO_GROUP = ("unassigned", "unknown")


def _escape(value) -> str:
    return str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _number(value) -> str:
    return repr(float(value)) if isinstance(value, float) else str(value)


def sample(name: str, labels: dict, value) -> str:
    text = ",".join(f'{key}="{_escape(v)}"' for key, v in labels.items())
    return f"{PREFIX}{name}{{{text}}} {_number(value)}" if text else f"{PREFIX}{name} {_number(value)}"


def header(name: str, kind: str, description: str) -> list[str]:
    return [f"# HELP {PREFIX}{name} {description}", f"# TYPE {PREFIX}{name} {kind}"]


def gauge(name: str, description: str, samples) -> list[str]:
    """The lines of a gauge; samples: [(labels, value)], those with the value None are left out"""
    return header(name, "gauge", description) + [sample(name, labels, v) for labels, v in samples if v is not None]


class _Metric:
    """Counted from the event loop and from the threads of the engine client"""
    kind = ""

    def __init__(self, name: str, description: str, labels: tuple[str, ...]):
        self.name = name
        self.description = description
        self.labels = labels
        self._lock = threading.Lock()
        self._series: dict[tuple, object] = {}

    def _key(self, labels: dict) -> tuple:
        if set(labels) != set(self.labels):
            raise ValueError(f"{self.name} has the labels {', '.join(self.labels)}")
        return tuple(str(labels[name]) for name in self.labels)

    def _new(self):
        raise NotImplementedError

    def touch(self, **labels):
        """The series exists from now on: Prometheus sees its first increase only when it saw the 0 before"""
        key = self._key(labels)
        with self._lock:
            self._series.setdefault(key, self._new())

    def keep_groups(self, names: set[str]):
        """Drop the series of groups that are gone"""
        if "group" not in self.labels:
            return
        at = self.labels.index("group")
        with self._lock:
            for key in [k for k in self._series if k[at] not in names and k[at] not in NO_GROUP]:
                del self._series[key]

    def clear(self):
        with self._lock:
            self._series.clear()


class Counter(_Metric):
    kind = "counter"

    def _new(self):
        return 0

    def inc(self, **labels):
        key = self._key(labels)
        with self._lock:
            self._series[key] = self._series.get(key, 0) + 1

    def value(self, **labels) -> int:
        with self._lock:
            return self._series.get(self._key(labels), 0)

    def render(self) -> list[str]:
        with self._lock:
            series = sorted(self._series.items())
        return header(self.name, self.kind, self.description) + [
            sample(self.name, dict(zip(self.labels, key)), value) for key, value in series
        ]


class Histogram(_Metric):
    kind = "histogram"

    def __init__(self, name: str, description: str, labels: tuple[str, ...], buckets: tuple):
        super().__init__(name, description, labels)
        self.buckets = buckets

    def _new(self):
        return [[0] * (len(self.buckets) + 1), 0.0]

    def observe(self, value: float, **labels):
        key = self._key(labels)
        with self._lock:
            counts_and_sum = self._series.setdefault(key, self._new())
            counts_and_sum[0][bisect_left(self.buckets, value)] += 1
            counts_and_sum[1] += value

    def count(self, **labels) -> int:
        with self._lock:
            found = self._series.get(self._key(labels))
            return sum(found[0]) if found else 0

    def render(self) -> list[str]:
        with self._lock:
            series = sorted((key, list(counts), total) for key, (counts, total) in self._series.items())
        lines = header(self.name, self.kind, self.description)
        for key, counts, total in series:
            labels = dict(zip(self.labels, key))
            running = 0
            for bound, count in zip((*self.buckets, "+Inf"), counts):
                running += count
                lines.append(sample(f"{self.name}_bucket", {**labels, "le": bound}, running))
            lines.append(sample(f"{self.name}_sum", labels, total))
            lines.append(sample(f"{self.name}_count", labels, running))
        return lines


ACTIONS = Counter("actions_total", "Scaling actions since start", ("group", "action"))
FAILURES = Counter("failures_total", "Failed operations on the VMs and evaluations of the group since start",
                   ("group", "operation"))
LAUNCH_DURATION = Histogram(
    "launch_duration_seconds", "From the creation of the VM until the instance is in service, hooks included",
    ("group",), (30, 60, 120, 300, 600, 900, 1800, 3600))
REFRESHES = Counter("refreshes_total", "Ended instance refreshes since start", ("group", "status"))
NOTIFICATIONS = Counter("notifications_total", "Messages to the notification targets since start: delivered, "
                        "retried (a failed attempt that is repeated), failed (given up)", ("target", "type", "result"))
REQUEST_DURATION = Histogram(
    "request_duration_seconds", "Requests to the engine, the provider and the metrics source",
    ("service",), (0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120))
REQUEST_ERRORS = Counter("request_errors_total", "Failed requests by HTTP status, or timeout, connection, error",
                         ("service", "reason"))

ALL = (ACTIONS, FAILURES, LAUNCH_DURATION, REFRESHES, NOTIFICATIONS, REQUEST_DURATION, REQUEST_ERRORS)

ENGINE = "engine"
PROVIDER = "provider"

# FAILURES: the VM was not created, did not get in service, was not deleted (retried); the
# evaluation of the group raised
CREATE, LAUNCH, DELETE, EVALUATE = OPERATIONS = ("create", "launch", "delete", "evaluate")
ACTION_NAMES = ("instance_created", "instance_deleted", "scale_up", "scale_down")
REFRESH_ENDINGS = tuple(s for s in lifecycle.REFRESH_STATUSES if s not in lifecycle.REFRESH_ACTIVE)
NOTIFICATION_RESULTS = DELIVERED, RETRIED, NOT_DELIVERED = ("delivered", "retried", "failed")


def reason_of(error: BaseException) -> str:
    """The reason label of a failed request: few values, never the text of the error"""
    for attribute in ("status", "code"):
        status = getattr(error, attribute, None)
        if isinstance(status, int) and 400 <= status < 600:
            return str(status)
    kind = type(error).__name__.lower()
    # the engine SDK reports a timeout while it reads the answer as a plain error
    if isinstance(error, (asyncio.TimeoutError, TimeoutError)) or "timeout" in kind or "timed out" in str(error).lower():
        return "timeout"
    if isinstance(error, OSError) or "connection" in kind \
            or type(error).__module__.split(".")[0] in ("ovirtsdk4", "aiohttp"):
        return "connection"
    return "error"


@contextmanager
def request(service: str, expected=lambda error: False):
    """Time a request and count its error, unless `expected` (a 404 that only means: gone)"""
    started = time.monotonic()
    try:
        yield
    except Exception as e:
        if not expected(e):
            REQUEST_ERRORS.inc(service=service, reason=reason_of(e))
        raise
    finally:
        REQUEST_DURATION.observe(time.monotonic() - started, service=service)


def keep_groups(names: set[str]):
    for metric in ALL:
        metric.keep_groups(names)


def touch_group(name: str):
    """The counters of a group start at 0"""
    for action in ACTION_NAMES:
        ACTIONS.touch(group=name, action=action)
    for operation in OPERATIONS:
        FAILURES.touch(group=name, operation=operation)
    for status in REFRESH_ENDINGS:
        REFRESHES.touch(group=name, status=status)
    LAUNCH_DURATION.touch(group=name)


def render() -> list[str]:
    return [line for metric in ALL for line in metric.render()]


def reset():
    """Tests only"""
    for metric in ALL:
        metric.clear()
