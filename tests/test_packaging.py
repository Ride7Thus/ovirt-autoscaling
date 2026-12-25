"""packaging/: the prepare script and what the units, Apache and the defaults must agree on"""
import os
import re
import subprocess
import sys
from pathlib import Path

from ovirt_autoscaling import config

PACKAGING = Path(__file__).parent.parent / "packaging"

PROTOCOLS = """\
ENGINE_FQDN=engine.example.com
ENGINE_PROXY_ENABLED=true
ENGINE_PROXY_HTTPS_PORT=443
"""


def prepare(tmp_path: Path, conf_d: Path) -> subprocess.CompletedProcess:
    ca = tmp_path / "ca.pem"
    ca.write_text("-----BEGIN CERTIFICATE-----\n")
    env = dict(os.environ, OVIRT_AUTOSCALING_ENGINE_CONF_D=str(conf_d), OVIRT_AUTOSCALING_ENGINE_CA=str(ca),
               OVIRT_AUTOSCALING_RUN_DIR=str(tmp_path / "run"))
    return subprocess.run([sys.executable, "-I", str(PACKAGING / "libexec" / "prepare")],
                          env=env, capture_output=True, text=True)


def test_prepare_writes_the_engine_url_ca_and_root_path(tmp_path):
    conf_d = tmp_path / "engine.conf.d"
    conf_d.mkdir()
    (conf_d / "10-setup-protocols.conf").write_text(PROTOCOLS)
    (conf_d / "20-local.conf").write_text('ENGINE_PROXY_HTTPS_PORT="8443"\n')
    prepare(tmp_path, conf_d)  # exits 1 here: no user ovirt-autoscaling for unit.env

    values = config.load([tmp_path / "run" / "auto.conf"], environ={})
    assert values["OVIRT_URL"] == "https://engine.example.com:8443/ovirt-engine/api"
    assert values["OVIRT_CA_FILE"] == str(tmp_path / "run" / "ca.pem")
    assert (tmp_path / "run" / "ca.pem").read_text().startswith("-----BEGIN")
    assert values["API_ROOT_PATH"] == "/ovirt-autoscaling-api"


def test_prepare_off_the_engine_host_leaves_the_engine_to_the_configuration(tmp_path):
    result = prepare(tmp_path, tmp_path / "missing")
    assert "not the engine host" in result.stderr
    values = config.load([tmp_path / "run" / "auto.conf"], environ={})
    assert values["OVIRT_URL"] is None and values["API_ROOT_PATH"] == "/ovirt-autoscaling-api"


def test_apache_units_and_defaults_agree(monkeypatch):
    httpd = (PACKAGING / "httpd" / "z-ovirt-autoscaling-api.conf").read_text()
    port = config.OPTIONS["API_PORT"].default
    assert config.OPTIONS["API_HOST"].default == "127.0.0.1"
    assert f"ProxyPass http://127.0.0.1:{port}/" in httpd
    root_path = re.search(r"^ROOT_PATH = '(.*)'$", (PACKAGING / "libexec" / "prepare").read_text(), re.M).group(1)
    assert f"<Location {root_path}/>" in httpd
    for spec in PACKAGING.glob("*.spec"):
        found = re.search(r"%global api_port (\d+)", spec.read_text())
        assert found is None or int(found.group(1)) == port, spec.name
    # the setup callback the SSO client is registered with is the proxied API
    from ovirt_autoscaling import setup_tool

    monkeypatch.setattr(config, "OVIRT_URL", "https://engine.example.com/ovirt-engine/api")
    assert setup_tool._default_callback_prefix() == f"https://engine.example.com{root_path}/"
