"""Metrics from oVirt DWH: averages of vm_samples_history, the source choice, the DWH configuration"""
import asyncio
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from ovirt_autoscaling.db.setup import SetupError
from ovirt_autoscaling.metrics.dwh import DwhSource, dwh_url, read_dwh_config
from ovirt_autoscaling.metrics.service import MetricsAnalyzer, PrometheusSource, make_source
from tests.test_migrate import _execute, new_database, requires_postgres  # noqa: F401 - fixture

# The columns of ovirt_engine_history.vm_samples_history the source reads (the table has more)
SAMPLES_DDL = """
CREATE TABLE vm_samples_history (
    history_id SERIAL PRIMARY KEY,
    history_datetime TIMESTAMP WITH TIME ZONE NOT NULL,
    vm_id UUID NOT NULL,
    vm_status SMALLINT NOT NULL,
    cpu_usage_percent SMALLINT DEFAULT 0,
    memory_usage_percent SMALLINT DEFAULT 0
)
"""

VM_A, VM_B, VM_C = (str(uuid.uuid4()) for _ in range(3))

DWH_CONF = '''\
DWH_DB_HOST="dwh.example.com"
DWH_DB_PORT="5432"
DWH_DB_USER="ovirt_engine_history"
DWH_DB_PASSWORD="p\\:ss"
DWH_DB_DATABASE="ovirt_engine_history"
DWH_DB_SECURED="True"
DWH_DB_SECURED_VALIDATION="False"
'''


def sample(vm_id, seconds_ago, cpu, ram=50):
    cpu = "NULL" if cpu is None else cpu
    return (
        "INSERT INTO vm_samples_history (history_datetime, vm_id, vm_status, cpu_usage_percent, memory_usage_percent) "
        f"VALUES (now() - make_interval(secs => {seconds_ago}), '{vm_id}', 1, {cpu}, {ram})"
    )


@pytest.fixture
def dwh(new_database):  # noqa: F811
    """A database with the samples of three VMs: A and B in the window, C only long ago"""
    url = new_database()
    asyncio.run(_execute(
        url, SAMPLES_DDL,
        sample(VM_A, 30, 20, ram=10), sample(VM_A, 90, 40, ram=30), sample(VM_A, 150, None, ram=20),
        sample(VM_A, 600, 90, ram=90),           # outside a 3-minute window
        sample(VM_B, 60, 60, ram=70),
        sample(VM_C, 3600, 99),
    ))
    return url


def with_source(url, fn):
    async def run():
        source = DwhSource(url)
        try:
            return await fn(source)
        finally:
            await source.close()
    return asyncio.run(run())


@requires_postgres
def test_averages_per_vm_and_over_the_group_in_the_window(dwh):
    async def scenario(source):
        vms = {VM_A: "a", VM_B: "b", VM_C: "c"}
        # A: (20 + 40) / 2, the NULL sample and the one 10 minutes ago are left out; C has none
        assert await source.per_vm("cpu", vms, 3) == {VM_A: 30.0, VM_B: 60.0}
        assert await source.average("cpu", vms, 3) == 45.0
        assert await source.per_vm("RAM", vms, 3) == {VM_A: 20.0, VM_B: 70.0}
        assert await source.per_vm("cpu", vms, 15) == {VM_A: 50.0, VM_B: 60.0}

        # a window shorter than the sampling interval is widened to 2 minutes
        assert await source.per_vm("cpu", {VM_A: "a"}, 1) == {VM_A: 30.0}

        with pytest.raises(ValueError, match="No samples"):
            await source.average("cpu", {VM_C: "c"}, 3)
        assert await source.per_vm("cpu", {"not-a-uuid": "x"}, 3) == {}
        with pytest.raises(ValueError, match="Invalid metric"):
            await source.per_vm("disk", vms, 3)
        await source.check()

    with_source(dwh, scenario)


@requires_postgres
def test_no_samples_are_no_data_not_an_idle_group(dwh):
    now = datetime.now(timezone.utc)
    rule = SimpleNamespace(metric_name="cpu", comparison_operator=">", threshold=70, evaluation_period=3)
    old = SimpleNamespace(instance_id=VM_C, provisioned_at=None)

    async def scenario(source):
        analyzer = MetricsAnalyzer(source, kubernetes=SimpleNamespace(close=lambda: None))
        [evaluation] = await analyzer.analyze("g", [rule], [old], {VM_C: "c"}, now)
        assert evaluation.value is None and not evaluation.triggered

        [evaluation] = await analyzer.analyze(
            "g", [rule], [old, SimpleNamespace(instance_id=VM_B, provisioned_at=None)], {VM_B: "b", VM_C: "c"}, now
        )
        assert evaluation.value == 60.0

        # loads for picking instances to drain: no samples count as busy
        assert await analyzer.get_instance_loads("g", {VM_A: "a", VM_C: "c"}, "cpu") == {VM_A: 30.0, VM_C: 100.0}

    with_source(dwh, scenario)


@requires_postgres
def test_dwh_outage_is_no_data(new_database):  # noqa: F811
    url = new_database()  # no vm_samples_history table
    rule = SimpleNamespace(metric_name="ram", comparison_operator=">", threshold=70, evaluation_period=3)

    async def scenario(source):
        analyzer = MetricsAnalyzer(source, kubernetes=SimpleNamespace())
        [evaluation] = await analyzer.analyze(
            "g", [rule], [SimpleNamespace(instance_id=VM_A, provisioned_at=None)], {VM_A: "a"}
        )
        assert evaluation.value is None

    with_source(url, scenario)


def test_source_is_chosen_by_configuration(monkeypatch):
    from ovirt_autoscaling import config

    assert isinstance(make_source("prometheus"), PrometheusSource)
    with pytest.raises(ValueError, match="not one of prometheus, dwh"):
        make_source("graphite")

    monkeypatch.setattr(config, "DWH_URL", None)
    with pytest.raises(ValueError, match=r"\[DWH\] url is not set"):
        make_source("dwh")
    monkeypatch.setattr(config, "DWH_URL", "postgresql://u:p@dwh/ovirt_engine_history")
    source = make_source("DWH")
    assert isinstance(source, DwhSource) and source.min_evaluation_period == 2
    with pytest.raises(ValueError, match="PostgreSQL"):
        DwhSource("mariadb://u:p@dwh/history")


def test_dwh_address_comes_from_the_engine_configuration(tmp_path):
    with pytest.raises(SetupError, match="is DWH installed"):
        read_dwh_config([tmp_path / "missing.conf"])

    (tmp_path / "10-setup-dwh-database.conf").write_text(DWH_CONF)
    db = read_dwh_config([tmp_path / "missing.conf", tmp_path / "10-setup-dwh-database.conf"])
    url = dwh_url(db)
    assert (url.username, url.password, url.host, url.database) == (
        "ovirt_engine_history", "p:ss", "dwh.example.com", "ovirt_engine_history"
    )
    assert url.query == {"ssl": "require"}
