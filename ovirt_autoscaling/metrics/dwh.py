"""
Metrics from oVirt DWH: the samples the engine history keeps of every VM.

ovirt-engine-dwhd copies the VM statistics of the engine into
ovirt_engine_history.vm_samples_history about once a minute (cpu_usage_percent and
memory_usage_percent, 0-100, as WebAdmin shows them), so a rule needs a window of
at least two minutes to see a sample of every VM.

engine-setup writes the address of the DWH database for the engine to
/etc/ovirt-engine/engine.conf.d/10-setup-dwh-database.conf (DWH_DB_HOST, ...);
`ovirt-autoscaling-setup metrics --dwh` turns it into [DWH] url.
"""
import logging
import uuid
from pathlib import Path

from sqlalchemy import bindparam, text
from sqlalchemy.engine import URL

from ovirt_autoscaling import config, telemetry

logger = logging.getLogger(__name__)

ENGINE_DWH_CONFIG = Path("/etc/ovirt-engine/engine.conf.d/10-setup-dwh-database.conf")
DWHD_CONFIG = Path("/etc/ovirt-engine-dwh/ovirt-engine-dwhd.conf.d/10-setup-database.conf")

# Samples arrive about once a minute: a shorter window may hold none of a VM
MIN_WINDOW_MINUTES = 2

COLUMNS = {"cpu": "cpu_usage_percent", "ram": "memory_usage_percent"}


def _samples_query(column: str):
    return text(
        f"SELECT vm_id, avg({column}) AS value FROM vm_samples_history "
        f"WHERE vm_id IN :vm_ids AND {column} IS NOT NULL "
        "AND history_datetime >= now() - make_interval(mins => :minutes) "
        "GROUP BY vm_id"
    ).bindparams(bindparam("vm_ids", expanding=True))


def _vm_uuids(vm_ids) -> dict[uuid.UUID, str]:
    result = {}
    for vm_id in vm_ids:
        try:
            result[uuid.UUID(str(vm_id))] = str(vm_id)
        except ValueError:
            logger.warning(f"[dwh] '{vm_id}' is not a VM id")
    return result


class DwhSource:
    """Averages of vm_samples_history over the window, on the clock of the DWH database"""

    name = "dwh"
    min_evaluation_period = MIN_WINDOW_MINUTES

    def __init__(self, url: str | URL | None = None, timeout: int | None = None, schema: str = ""):
        from ovirt_autoscaling.db.database import async_url

        url = url or config.DWH_URL
        if not url:
            raise ValueError("[DWH] url is not set: run `ovirt-autoscaling-setup metrics --dwh`")
        self.url = async_url(url)
        if self.url.get_backend_name() != "postgresql":
            raise ValueError("[DWH] url must point to the PostgreSQL database of DWH (ovirt_engine_history)")
        self.timeout = timeout or config.DWH_TIMEOUT
        self.schema = schema  # tests only: the fixture table lives in a schema of its own
        self._engine = None

    def _get_engine(self):
        if self._engine is None:
            from ovirt_autoscaling.db.database import make_engine

            self._engine = make_engine(
                self.url, schema=self.schema, pool_size=2, max_overflow=2,
                connect_args={"command_timeout": self.timeout, "timeout": self.timeout},
            )
        return self._engine

    async def close(self):
        if self._engine is not None:
            await self._engine.dispose()
            self._engine = None

    async def per_vm(self, metric: str, vms: dict[str, str], minutes: int) -> dict[str, float]:
        """{VM id: average over the last `minutes`}; VMs without samples are left out"""
        column = COLUMNS.get(metric.lower())
        if column is None:
            raise ValueError(f"Invalid metric type for DWH: {metric}")
        ids = _vm_uuids(vms)
        if not ids:
            return {}
        minutes = max(int(minutes), MIN_WINDOW_MINUTES)
        with telemetry.request(self.name):
            async with self._get_engine().connect() as conn:
                rows = await conn.execute(_samples_query(column), {"vm_ids": list(ids), "minutes": minutes})
            return {ids[row.vm_id]: float(row.value) for row in rows if row.value is not None}

    async def average(self, metric: str, vms: dict[str, str], minutes: int) -> float:
        """Mean of the VM averages; raises when no VM has samples (no data is not 0%)"""
        values = await self.per_vm(metric, vms, minutes)
        if not values:
            raise ValueError("No samples of these VMs in DWH")
        return sum(values.values()) / len(values)

    async def check(self) -> None:
        """Raises unless the samples table can be read"""
        async with self._get_engine().connect() as conn:
            await conn.execute(text("SELECT 1 FROM vm_samples_history LIMIT 1"))


def read_dwh_config(paths=(ENGINE_DWH_CONFIG, DWHD_CONFIG)):
    """The DWH database as engine-setup recorded it (DWH_DB_* keys), from the first file found"""
    from ovirt_autoscaling import host
    from ovirt_autoscaling.db.setup import SetupError, parse_engine_config

    for path in map(host.path, paths):
        if path.exists():
            return parse_engine_config(path.read_text(encoding="utf-8"), prefix="DWH")
    raise SetupError(
        f"{' and '.join(map(str, paths))} not found: is DWH installed? Use --dwh-url for a DWH database elsewhere"
    )


def dwh_url(db) -> URL:
    from ovirt_autoscaling.db.setup import engine_url

    return engine_url(db, db.password, role=db.user)
