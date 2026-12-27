"""Configuration: defaults, ini files, conf.d drop-ins and environment overrides"""
import logging

import pytest

from ovirt_autoscaling import config


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return path


def test_defaults_without_files_or_environment(tmp_path):
    values = config.load(config.config_files(tmp_path / "etc", tmp_path / "run"), environ={})
    assert (values["API_HOST"], values["API_PORT"], values["API_ROOT_PATH"]) == ("127.0.0.1", 8098, None)
    assert values["API_RELOAD"] is False
    assert values["SOFT_SCALE_DOWN_DIVISOR"] == 10.0
    assert values["OVIRT_URL"] is None


def test_files_override_in_order_and_the_environment_wins(tmp_path):
    etc, run = tmp_path / "etc", tmp_path / "run"
    write(run / "auto.conf", "[OVIRT]\nurl = https://engine/ovirt-engine/api\nca-file = /etc/pki/ca.pem\n")
    write(etc / "ovirt-autoscaling.conf", "[CONTROLLER]\ninterval = 20\n[API]\nreload = yes\n")
    write(etc / "conf.d" / "20-site.conf", "[CONTROLLER]\ninterval = 60\n")
    write(etc / "conf.d" / "10-database.conf", "[DATABASE]\nurl = sqlite+aiosqlite:///a.db\n[CONTROLLER]\ninterval = 40\n")
    write(etc / "conf.d" / "ignored.conf.rpmsave", "[CONTROLLER]\ninterval = 1\n")
    environ = {"OVIRT_AUTOSCALING__OVIRT__CA_FILE": "/run/secrets/ca.pem", "OVIRT_AUTOSCALING__API__PORT": "8000"}

    values = config.load(config.config_files(etc, run), environ=environ)

    assert values["OVIRT_URL"] == "https://engine/ovirt-engine/api"  # from auto.conf
    assert values["OVIRT_CA_FILE"] == "/run/secrets/ca.pem"            # the environment wins
    assert values["SCALING_CONTROLLER_INTERVAL"] == 60                 # conf.d in name order
    assert values["DATABASE_URL"] == "sqlite+aiosqlite:///a.db"
    assert values["API_RELOAD"] is True and values["API_PORT"] == 8000


def test_section_and_key_names_are_case_insensitive_and_values_keep_percent(tmp_path):
    path = write(tmp_path / "a.conf", "[database]\nURL = postgresql+asyncpg://u:p%40ss@db/ovirt\n")
    assert config.load([path], environ={})["DATABASE_URL"] == "postgresql+asyncpg://u:p%40ss@db/ovirt"


@pytest.mark.parametrize("text, message", [
    ("[CONTROLLER]\ninterval = often\n", "interval: 'often' is not a number"),
    ("[API]\nreload = maybe\n", "reload: 'maybe' is not a boolean"),
])
def test_bad_values_are_reported_with_their_option(tmp_path, text, message):
    with pytest.raises(ValueError, match=message):
        config.load([write(tmp_path / "a.conf", text)], environ={})


def test_unknown_options_are_logged(tmp_path, caplog):
    path = write(tmp_path / "a.conf", "[JENKINS]\nurl = https://jenkins\n")
    with caplog.at_level(logging.WARNING, logger=config.__name__):
        config.load([path], environ={})
    assert "Unknown option [JENKINS] url" in caplog.text


def test_the_kubernetes_section_of_before_2_1_gets_one_warning(tmp_path, caplog):
    path = write(tmp_path / "a.conf", "[KUBERNETES]\napi-url = https://k8s:6443\ntoken = secret\n")
    with caplog.at_level(logging.WARNING, logger=config.__name__):
        config.load([path], environ={})
    assert caplog.text.count("[config]") == 1
    assert "[KUBERNETES] is ignored: since 2.1" in caplog.text and "secret" not in caplog.text


def test_missing_required_names_the_options(monkeypatch):
    monkeypatch.setattr(config, "OVIRT_URL", "https://engine/ovirt-engine/api")
    monkeypatch.setattr(config, "OVIRT_PASSWORD", None)
    monkeypatch.setattr(config, "OVIRT_PASSWORD_FILE", None)
    assert "[OVIRT] url" not in config.missing_required()
    assert "[OVIRT] password (or password-file)" in config.missing_required()


def test_the_password_may_come_from_a_file(tmp_path, monkeypatch):
    """The first line of [OVIRT] password-file; with password too, or unreadable, it is an error"""
    secret = write(tmp_path / "engine.secret", "s3cret\nignored\n")
    monkeypatch.setattr(config, "OVIRT_PASSWORD", None)
    monkeypatch.setattr(config, "OVIRT_PASSWORD_FILE", str(secret))
    monkeypatch.setattr(config, "OVIRT_USERNAME", "ovirt-autoscaling@internal")
    monkeypatch.setattr(config, "LB_USERNAME", None)
    assert config.ovirt_password() == "s3cret"
    assert config.lb_settings()["password"] == "s3cret"
    assert not any("password" in m for m in config.missing_required())

    monkeypatch.setattr(config, "OVIRT_PASSWORD", "other")
    assert config.ovirt_password() is None
    assert "[OVIRT] password and password-file are both set: keep one" in config.missing_required()

    monkeypatch.setattr(config, "OVIRT_PASSWORD", None)
    monkeypatch.setattr(config, "OVIRT_PASSWORD_FILE", str(tmp_path / "missing"))
    assert [m for m in config.missing_required() if "password-file cannot be read" in m]
    write(tmp_path / "empty", "\n")
    monkeypatch.setattr(config, "OVIRT_PASSWORD_FILE", str(tmp_path / "empty"))
    assert [m for m in config.missing_required() if "password-file is empty" in m]
