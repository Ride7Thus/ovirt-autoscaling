"""
Runtime configuration, read once at import.

Sources, each overriding the previous one (like ovirt-provider-ovn):

1. the defaults below;
2. /run/ovirt-autoscaling/auto.conf: values found on the engine host at service start;
3. /etc/ovirt-autoscaling/ovirt-autoscaling.conf;
4. /etc/ovirt-autoscaling/conf.d/*.conf, in name order;
5. environment variables OVIRT_AUTOSCALING__<SECTION>__<KEY>, e.g.
   OVIRT_AUTOSCALING__DATABASE__URL or OVIRT_AUTOSCALING__CONTROLLER__INTERVAL
   ('-' in a key is written as '_'), for containers.

The directories can be moved with OVIRT_AUTOSCALING_CONF_DIR and OVIRT_AUTOSCALING_RUN_DIR.
Every option is also a module attribute (OPTIONS maps it to its section and key), so the
code reads config.DATABASE_URL and tests can monkeypatch it.
"""
import configparser
import logging
import os
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger(__name__)

ENV_PREFIX = "OVIRT_AUTOSCALING__"
# Sections of former releases: one warning names each instead of one per option
RETIRED_SECTIONS = {
    "KUBERNETES": "since 2.1 the service does not call Kubernetes (a client drains its nodes in lifecycle hooks)",
}
CONF_DIR = Path(os.getenv("OVIRT_AUTOSCALING_CONF_DIR", "/etc/ovirt-autoscaling"))
RUN_DIR = Path(os.getenv("OVIRT_AUTOSCALING_RUN_DIR", "/run/ovirt-autoscaling"))


@dataclass(frozen=True)
class Option:
    section: str
    key: str
    default: object
    kind: type = str


def _options() -> dict[str, Option]:
    o = Option
    return {
        # --- Database ---
        # postgresql://, mariadb://, mysql:// or sqlite:///<path>; the async driver is chosen automatically
        "DATABASE_URL": o("DATABASE", "url", "postgresql+asyncpg://postgres:postgres@localhost:5432/postgres"),
        # PostgreSQL only: schema of the tables, e.g. ovirt_autoscaling inside the engine database
        "DATABASE_SCHEMA": o("DATABASE", "schema", None),
        # Fernet keys of the secrets stored in the database (secret_box.py); not set:
        # <configuration directory>/secret.key, created by ovirt-autoscaling-prepare
        "DATABASE_SECRET_KEY_FILE": o("DATABASE", "secret-key-file", None),

        # --- API ---
        # Behind the engine's Apache (/ovirt-autoscaling-api/ -> 127.0.0.1:8098)
        "API_HOST": o("API", "host", "127.0.0.1"),
        "API_PORT": o("API", "port", 8098, int),
        # The path prefix the proxy serves the API at (links of /docs); written to auto.conf
        "API_ROOT_PATH": o("API", "root-path", None),
        # The URL VMs and hook consumers reach the API at ({{ api_url }}, CompleteUrl of lifecycle
        # messages); not set: https://<host of [OVIRT] url>/ovirt-autoscaling-api
        "API_PUBLIC_URL": o("API", "public-url", None),
        # GET /metrics asks for 'Authorization: Bearer <this token>'; not set: it is open
        "API_METRICS_TOKEN": o("API", "metrics-token", None),
        "API_RELOAD": o("API", "reload", False, bool),
        "LOG_LEVEL": o("LOGGING", "level", "INFO"),

        # --- Authorization of API users: SSO tokens of the engine, like ovirt-provider-ovn ---
        # role: users with admin-role-id; group: members of the admin group; username: admin-user-name only
        "AUTH_PLUGIN": o("AUTH", "auth-plugin", "role"),
        # The SSO client of the service, registered by `ovirt-autoscaling-setup sso`
        "AUTH_SSO_CLIENT_ID": o("AUTH", "sso-client-id", "ovirt-autoscaling"),
        "AUTH_SSO_CLIENT_SECRET": o("AUTH", "sso-client-secret", None),
        "AUTH_ADMIN_USER_NAME": o("AUTH", "admin-user-name", "admin@internal"),
        # SuperUser; 'system': the role assigned on the System object, 'any': on any object
        "AUTH_ADMIN_ROLE_ID": o("AUTH", "admin-role-id", "00000000-0000-0000-0000-000000000001"),
        "AUTH_ADMIN_ROLE_SCOPE": o("AUTH", "admin-role-scope", "system"),
        "AUTH_ADMIN_GROUP_ATTRIBUTE_NAME": o(
            "AUTH", "admin-group-attribute-name",
            "AAA_AUTHZ_GROUP_NAME;java.lang.String;0eebe54f-b429-44f3-aa80-4704cbb16835",
        ),
        "AUTH_ADMIN_GROUP_ATTRIBUTE_VALUE": o("AUTH", "admin-group-attribute-value", None),
        # Users with this role (scope admin-role-scope) may read the metadata of instances
        # (GET /v2/instances/{id}/metadata) and nothing else: the account of
        # ovirt-ovn-metadata-agent-autoscaling on the hosts. ReadOnlyAdmin, the role the
        # metadata agent's account has; empty: only the users of the API and the instances
        "AUTH_METADATA_READER_ROLE_ID": o("AUTH", "metadata-reader-role-id", "def0000c-0000-0000-0000-def00000000c"),
        # Seconds a successful token check is remembered (failures never are)
        "AUTH_TOKEN_CACHE_SECONDS": o("AUTH", "token-cache-seconds", 60, int),
        "AUTH_TIMEOUT": o("AUTH", "timeout", 30, int),

        # --- oVirt engine ---
        "OVIRT_URL": o("OVIRT", "url", None),
        "OVIRT_USERNAME": o("OVIRT", "username", None),
        "OVIRT_PASSWORD": o("OVIRT", "password", None),
        # The password as the first line of a file instead (written by `ovirt-autoscaling-setup
        # engine-user`); give password or password-file, not both
        "OVIRT_PASSWORD_FILE": o("OVIRT", "password-file", None),
        "OVIRT_CA_FILE": o("OVIRT", "ca-file", None),
        "OVIRT_VM_READY_TIMEOUT": o("OVIRT", "vm-ready-timeout", 1800, int),
        "OVIRT_VM_READY_INTERVAL": o("OVIRT", "vm-ready-interval", 5, int),
        "OVIRT_VM_IP_TIMEOUT": o("OVIRT", "vm-ip-timeout", 600, int),
        "OVIRT_SHUTDOWN_RETRIES": o("OVIRT", "shutdown-retries", 3, int),
        "OVIRT_SHUTDOWN_TIMEOUT": o("OVIRT", "shutdown-timeout", 60, int),
        # Parallel oVirt API connections (one per worker thread) and the timeout of a single request
        "OVIRT_CONNECTIONS": o("OVIRT", "connections", 4, int),
        "OVIRT_REQUEST_TIMEOUT": o("OVIRT", "request-timeout", 120, int),

        # --- Metrics of the cpu / ram rules ---
        # prometheus (libvirt exporter) or dwh (ovirt_engine_history.vm_samples_history)
        "METRICS_SOURCE": o("METRICS", "source", "prometheus"),
        "PROMETHEUS_URL": o("PROMETHEUS", "url", "http://localhost:9090"),
        "PROMETHEUS_TIMEOUT": o("PROMETHEUS", "timeout", 10, int),
        # PostgreSQL URL of the DWH database (ovirt_engine_history); written by `setup metrics --dwh`
        "DWH_URL": o("DWH", "url", None),
        "DWH_TIMEOUT": o("DWH", "timeout", 10, int),

        # --- Controller ---
        "SCALING_CONTROLLER_INTERVAL": o("CONTROLLER", "interval", 30, int),
        "SCALING_VM_START_RETRIES": o("CONTROLLER", "vm-start-retries", 30, int),
        "SCALING_VM_START_DELAY": o("CONTROLLER", "vm-start-delay", 15, int),
        "SCALING_DOWN_COOLDOWN_FACTOR": o("CONTROLLER", "scale-down-cooldown-factor", 3, int),
        "SOFT_SCALE_DOWN_DIVISOR": o("CONTROLLER", "soft-scale-down-divisor", 10.0, float),
        "CRITICAL_THRESHOLD_MULTIPLIER": o("CONTROLLER", "critical-threshold-multiplier", 1.5, float),
        "SCALE_UP_RATE_LIMIT_COUNT": o("CONTROLLER", "scale-up-rate-limit-count", 2, int),
        "SCALE_UP_RATE_LIMIT_WINDOW": o("CONTROLLER", "scale-up-rate-limit-window", 12, int),
        # Extra minutes an instance must be in service before its metrics are trusted
        "METRICS_MATURITY_BUFFER_MINUTES": o("CONTROLLER", "metrics-maturity-buffer-minutes", 1, int),
        # Failed instances older than this are physically removed from oVirt and DB
        "FAILED_INSTANCE_CLEANUP_MINUTES": o("CONTROLLER", "failed-instance-cleanup-minutes", 10, int),
        # Safety net: instances not in service after this long are treated as permanently stuck
        "PROVISION_HARD_TIMEOUT_MINUTES": o("CONTROLLER", "provision-hard-timeout-minutes", 120, int),
        "WATCHDOG_INTERVAL": o("CONTROLLER", "watchdog-interval", 60, int),
        "ORPHAN_CLEANUP_INTERVAL": o("CONTROLLER", "orphan-cleanup-interval", 300, int),
        # Repeated warnings (limit reached, all nodes protected, ...) are sent to oVirt at most this often
        "NOTIFICATION_THROTTLE_SECONDS": o("CONTROLLER", "notification-throttle-seconds", 3600, int),
        # Seconds the leader lease lasts without renewal (0: 3 controller intervals); only one
        # controller per database is active at a time
        "LEADER_LEASE_TTL": o("CONTROLLER", "leader-lease-ttl", 0, int),
        # Worker threads for the other synchronous calls (DNS resolution, ...)
        "THREAD_POOL_SIZE": o("CONTROLLER", "thread-pool-size", 32, int),
        # Scaling activities older than this are removed
        "ACTIVITY_RETENTION_DAYS": o("CONTROLLER", "activity-retention-days", 42, int),
        # Seconds between two health checks of the instances of a group
        "HEALTH_CHECK_INTERVAL": o("CONTROLLER", "health-check-interval", 30, int),
        # Seconds a VM may be 'unknown' (the engine lost its host, the VM may well be running)
        # before it is unhealthy; 0: on two checks in a row, like a VM that is down
        "UNKNOWN_VM_TIMEOUT": o("CONTROLLER", "unknown-vm-timeout", 600, int),

        # --- Load balancers of ovirt-provider-ovn (Octavia API) ---
        # Keystone v2.0 of the provider: its catalog gives the load-balancer and network
        # endpoints; not set: https://<host of [OVIRT] url>:35357/v2.0
        "LB_KEYSTONE_URL": o("LOAD_BALANCING", "keystone-url", None),
        # The account of the provider (an engine user, user@profile); not set: [OVIRT] username / password
        "LB_USERNAME": o("LOAD_BALANCING", "username", None),
        "LB_PASSWORD": o("LOAD_BALANCING", "password", None),
        # CA of the provider's certificate; not set: [OVIRT] ca-file
        "LB_CA_FILE": o("LOAD_BALANCING", "ca-file", None),
        "LB_TIMEOUT": o("LOAD_BALANCING", "timeout", 30, int),
        # A new instance that cannot be registered in its pools within this time fails
        "LB_REGISTER_TIMEOUT": o("LOAD_BALANCING", "register-timeout", 300, int),

        # --- Notifications: lifecycle hooks and group notifications ---
        # Seconds one delivery attempt may take, and the attempts after the first one
        "NOTIFICATIONS_TIMEOUT": o("NOTIFICATIONS", "timeout", 10, int),
        "NOTIFICATIONS_RETRIES": o("NOTIFICATIONS", "retries", 5, int),
    }


OPTIONS = _options()

_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off"}


def _convert(name: str, option: Option, raw: str):
    raw = raw.strip()
    if option.kind is bool:
        if raw.lower() in _TRUE:
            return True
        if raw.lower() in _FALSE:
            return False
        raise ValueError(f"[{option.section}] {option.key}: '{raw}' is not a boolean")
    if option.kind in (int, float):
        try:
            return option.kind(raw)
        except ValueError:
            raise ValueError(f"[{option.section}] {option.key}: '{raw}' is not a number") from None
    return raw or None


def config_files(conf_dir: Path = CONF_DIR, run_dir: Path = RUN_DIR) -> list[Path]:
    """The files read, lowest priority first (missing ones are skipped by the parser)"""
    drop_ins = sorted((conf_dir / "conf.d").glob("*.conf")) if (conf_dir / "conf.d").is_dir() else []
    return [run_dir / "auto.conf", conf_dir / "ovirt-autoscaling.conf", *drop_ins]


def _read(files: list[Path]) -> dict[tuple[str, str], str]:
    """{(SECTION, key): raw value} of the files, later files override earlier ones"""
    found = {}
    for path in files:
        parser = configparser.ConfigParser(interpolation=None)
        if not parser.read(str(path), encoding="utf-8"):
            continue
        for section in parser.sections():
            for key, value in parser[section].items():
                found[(section.upper(), key.lower())] = value
    return found


def load(files: list[Path] | None = None, environ=None) -> dict[str, object]:
    """Values of all options: defaults, then the files, then the environment"""
    environ = os.environ if environ is None else environ
    found = _read(config_files() if files is None else files)

    known = {(o.section, o.key) for o in OPTIONS.values()}
    unknown = sorted(set(found) - known)
    for section in sorted({section for section, _ in unknown if section in RETIRED_SECTIONS}):
        logger.warning(f"[config] [{section}] is ignored: {RETIRED_SECTIONS[section]}")
    for section, key in unknown:
        if section not in RETIRED_SECTIONS:
            logger.warning(f"[config] Unknown option [{section}] {key} is ignored")

    values = {}
    for name, option in OPTIONS.items():
        value = option.default
        if (option.section, option.key) in found:
            value = _convert(name, option, found[(option.section, option.key)])
        env = environ.get(f"{ENV_PREFIX}{option.section}__{option.key.replace('-', '_').upper()}")
        if env is not None:
            value = _convert(name, option, env)
        values[name] = value
    return values


globals().update(load())


def public_api_url() -> str | None:
    """[API] public-url, or the API behind the Apache of the engine of [OVIRT] url"""
    from urllib.parse import urlsplit

    values = globals()
    if values["API_PUBLIC_URL"]:
        return values["API_PUBLIC_URL"].rstrip("/")
    parts = urlsplit(values["OVIRT_URL"] or "")
    if parts.scheme and parts.netloc:
        return f"https://{parts.netloc}/ovirt-autoscaling-api"
    return None


def lb_settings() -> dict:
    """[LOAD_BALANCING] with its defaults from [OVIRT]: keystone_url, username, password, ca_file"""
    from urllib.parse import urlsplit

    values = globals()
    keystone = values["LB_KEYSTONE_URL"]
    if not keystone:
        host = urlsplit(values["OVIRT_URL"] or "").hostname
        keystone = f"https://{host}:35357/v2.0" if host else None
    # an account of its own, or the one of [OVIRT]
    own = bool(values["LB_USERNAME"])
    return {
        "keystone_url": keystone.rstrip("/") if keystone else None,
        "username": values["LB_USERNAME"] if own else values["OVIRT_USERNAME"],
        "password": values["LB_PASSWORD"] if own else ovirt_password(),
        "ca_file": values["LB_CA_FILE"] or values["OVIRT_CA_FILE"],
    }


def _password_problem() -> str | None:
    values = globals()
    if values["OVIRT_PASSWORD"] and values["OVIRT_PASSWORD_FILE"]:
        return "[OVIRT] password and password-file are both set: keep one"
    if values["OVIRT_PASSWORD_FILE"]:
        try:
            lines = Path(values["OVIRT_PASSWORD_FILE"]).read_text(encoding="utf-8").splitlines()
        except OSError as e:
            return f"[OVIRT] password-file cannot be read: {e.strerror} ({values['OVIRT_PASSWORD_FILE']})"
        if not lines or not lines[0].strip():
            return f"[OVIRT] password-file is empty ({values['OVIRT_PASSWORD_FILE']})"
    return None


def ovirt_password() -> str | None:
    """[OVIRT] password, or the first line of [OVIRT] password-file; None while misconfigured"""
    values = globals()
    if _password_problem():
        return None
    if values["OVIRT_PASSWORD_FILE"]:
        return Path(values["OVIRT_PASSWORD_FILE"]).read_text(encoding="utf-8").splitlines()[0].strip()
    return values["OVIRT_PASSWORD"]


def missing_required() -> list[str]:
    """Options without which the controller cannot talk to oVirt"""
    required = ("OVIRT_URL", "OVIRT_USERNAME", "OVIRT_CA_FILE")
    missing = [f"[{OPTIONS[name].section}] {OPTIONS[name].key}" for name in required if not globals()[name]]
    problem = _password_problem()
    if problem:
        missing.append(problem)
    elif not ovirt_password():
        missing.append("[OVIRT] password (or password-file)")
    return missing
