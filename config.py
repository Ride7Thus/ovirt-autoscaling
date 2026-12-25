"""
Runtime configuration. Every environment variable the service reads is declared here,
so defaults live in one place and are documented in README.md.
"""
import os


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def _bool(name: str, default: bool) -> bool:
    return os.getenv(name, str(default)).strip().lower() in ("1", "true", "yes", "on")


# --- Database ---
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+asyncpg://postgres:postgres@localhost:5432/postgres")

# --- API ---
API_HOST = os.getenv("API_HOST", "0.0.0.0")
API_PORT = _int("API_PORT", 8000)
API_RELOAD = _bool("API_RELOAD", False)
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

# --- oVirt ---
OS_AUTH_URL = os.getenv("OS_AUTH_URL")
OS_USERNAME = os.getenv("OS_USERNAME")
OS_PASSWORD = os.getenv("OS_PASSWORD")
OS_CACERT = os.getenv("OS_CACERT")
OVIRT_VM_READY_TIMEOUT = _int("OVIRT_VM_READY_TIMEOUT", 1800)
OVIRT_VM_READY_INTERVAL = _int("OVIRT_VM_READY_INTERVAL", 5)
OVIRT_VM_IP_TIMEOUT = _int("OVIRT_VM_IP_TIMEOUT", 600)
OVIRT_SHUTDOWN_RETRIES = _int("OVIRT_SHUTDOWN_RETRIES", 3)
OVIRT_SHUTDOWN_TIMEOUT = _int("OVIRT_SHUTDOWN_TIMEOUT", 60)
OVIRT_DISK_PREALLOCATED = _bool("OVIRT_DISK_PREALLOCATED", True)
# Parallel oVirt API connections (one per worker thread) and the timeout of a single request
OVIRT_CONNECTIONS = _int("OVIRT_CONNECTIONS", 4)
OVIRT_REQUEST_TIMEOUT = _int("OVIRT_REQUEST_TIMEOUT", 120)
# Worker threads for the other synchronous calls (python-jenkins, DNS resolution)
THREAD_POOL_SIZE = _int("THREAD_POOL_SIZE", 32)

# --- Prometheus ---
PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://localhost:9090")
PROMETHEUS_TIMEOUT = _int("PROMETHEUS_TIMEOUT", 10)

K8S_API_URL = os.getenv("K8S_API_URL")
K8S_TOKEN = os.getenv("K8S_TOKEN")
K8S_CA_DATA = os.getenv("K8S_CA_DATA")
K8S_TIMEOUT = _int("K8S_TIMEOUT", 10)
K8S_DRAIN_WARN_MINUTES = _int("K8S_DRAIN_WARN_MINUTES", 30)
K8S_NODE_DELETE_TIMEOUT = _int("K8S_NODE_DELETE_TIMEOUT", 300)
K8S_NODE_DELETE_INTERVAL = _int("K8S_NODE_DELETE_INTERVAL", 10)

# --- Jenkins (provisioning job + agent job checks) ---
JENKINS_URL = os.getenv("JENKINS_URL", "https://jenkins.xtools.tv")
JENKINS_USER = os.getenv("JENKINS_USER")
JENKINS_TOKEN = os.getenv("JENKINS_TOKEN")
JOB_NAME = os.getenv("JOB_NAME", "staging/ovirt-autoscaling/vm-rollup")
LOCATION = os.getenv("LOCATION")
ENVIRONMENT = os.getenv("ENVIRONMENT")
JENKINS_MAX_RETRIES = _int("JENKINS_MAX_RETRIES", 3)
JENKINS_RETRY_DELAY = _int("JENKINS_RETRY_DELAY", 60)
JENKINS_QUEUE_TIMEOUT = _int("JENKINS_QUEUE_TIMEOUT", 300)
JENKINS_BUILD_TIMEOUT = _int("JENKINS_BUILD_TIMEOUT", 1800)
# How many recent builds to scan when looking for the build of a given VM
JENKINS_BUILD_LOOKUP_DEPTH = _int("JENKINS_BUILD_LOOKUP_DEPTH", 50)
JENKINS_NODES_CACHE_TTL = _int("JENKINS_NODES_CACHE_TTL", 15)

# --- Job checks on workers ---
JOB_CHECK_TIMEOUT = _int("JOB_CHECK_TIMEOUT", 5)
GITLAB_RUNNER_METRICS_PORT = _int("GITLAB_RUNNER_METRICS_PORT", 9252)

# --- Controller ---
SCALING_CONTROLLER_INTERVAL = _int("SCALING_CONTROLLER_INTERVAL", 30)
SCALING_VM_START_RETRIES = _int("SCALING_VM_START_RETRIES", 30)
SCALING_VM_START_DELAY = _int("SCALING_VM_START_DELAY", 15)
SCALING_DOWN_COOLDOWN_FACTOR = _int("SCALING_DOWN_COOLDOWN_FACTOR", 3)
SOFT_SCALE_DOWN_DIVISOR = _float("SOFT_SCALE_DOWN_DIVISOR", 10)
CRITICAL_THRESHOLD_MULTIPLIER = _float("CRITICAL_THRESHOLD_MULTIPLIER", 1.5)
SCALE_UP_RATE_LIMIT_COUNT = _int("SCALE_UP_RATE_LIMIT_COUNT", 2)
SCALE_UP_RATE_LIMIT_WINDOW = _int("SCALE_UP_RATE_LIMIT_WINDOW", 12)
# Extra minutes an instance must be provisioned before its metrics are trusted
METRICS_MATURITY_BUFFER_MINUTES = _int("METRICS_MATURITY_BUFFER_MINUTES", 1)
# Failed instances older than this are physically removed from oVirt and DB
FAILED_INSTANCE_CLEANUP_MINUTES = _int("FAILED_INSTANCE_CLEANUP_MINUTES", 10)
# Safety net: unprovisioned instances older than this are treated as permanently stuck
PROVISION_HARD_TIMEOUT_MINUTES = _int("PROVISION_HARD_TIMEOUT_MINUTES", 120)
# A draining instance whose jobs cannot be checked (runner/agent unreachable) is deleted after this
DRAIN_UNREACHABLE_TIMEOUT_MINUTES = _int("DRAIN_UNREACHABLE_TIMEOUT_MINUTES", 30)
WATCHDOG_INTERVAL = _int("WATCHDOG_INTERVAL", 60)
ORPHAN_CLEANUP_INTERVAL = _int("ORPHAN_CLEANUP_INTERVAL", 300)
# Repeated warnings (limit reached, all instances busy, ...) are sent to oVirt at most this often
NOTIFICATION_THROTTLE_SECONDS = _int("NOTIFICATION_THROTTLE_SECONDS", 3600)
# Postgres advisory lock key: only one controller per database is active at a time
LEADER_LOCK_ID = _int("LEADER_LOCK_ID", 4_242_001)


def missing_required() -> list[str]:
    """Variables without which the controller cannot talk to oVirt."""
    required = {
        "OS_AUTH_URL": OS_AUTH_URL,
        "OS_USERNAME": OS_USERNAME,
        "OS_PASSWORD": OS_PASSWORD,
        "OS_CACERT": OS_CACERT,
    }
    return [name for name, value in required.items() if not value]


def missing_recommended() -> list[str]:
    """Variables without which provisioning (Jenkins) does not work as expected."""
    recommended = {
        "JENKINS_USER": JENKINS_USER,
        "JENKINS_TOKEN": JENKINS_TOKEN,
        "LOCATION": LOCATION,
        "ENVIRONMENT": ENVIRONMENT,
    }
    return [name for name, value in recommended.items() if not value]
