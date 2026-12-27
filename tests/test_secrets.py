"""Secrets in the database (secret_box.py): encryption, the secrets of 2.0 in the clear, rotation"""
import base64
import os

import pytest
from sqlalchemy import select

from ovirt_autoscaling import config, secret_box, setup_tool
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.db.models import NotificationTarget
from ovirt_autoscaling.notifications import channels
from ovirt_autoscaling.notifications.channels import DeliveryError, Target
from tests.conftest import requires_db, run_with_db
from tests.test_api_lifecycle import WEBHOOK, api


def fernet_key() -> str:
    return base64.urlsafe_b64encode(os.urandom(32)).decode()


@pytest.fixture
def key_file(tmp_path, monkeypatch):
    """A key file of its own, read again on every change"""
    path = tmp_path / "secret.key"
    path.write_text(f"# comment\n{fernet_key()}\n")
    monkeypatch.setattr(config, "DATABASE_SECRET_KEY_FILE", str(path))
    monkeypatch.setattr(secret_box, "_cache", None)
    return path


def rewrite(path, text):
    path.write_text(text)
    # a new mtime even within the resolution of the file system
    stat = path.stat()
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000_000))


def test_a_secret_is_stored_encrypted_and_revealed(key_file):
    stored = secret_box.encrypt("s3cret")
    assert stored.startswith("enc:v1:") and "s3cret" not in stored
    assert secret_box.reveal(stored) == "s3cret"
    assert secret_box.encrypt(stored) == stored  # not twice
    assert secret_box.encrypt(None) is None and secret_box.encrypt("") == ""
    # a secret of 2.0 in the clear is read as it is
    assert secret_box.reveal("plain") == "plain" and secret_box.reveal(None) is None


def test_without_a_usable_key_nothing_is_encrypted_or_revealed(key_file, tmp_path, monkeypatch):
    stored = secret_box.encrypt("s3cret")
    rewrite(key_file, f"{fernet_key()}\n")  # another key
    with pytest.raises(secret_box.SecretKeyError, match="cannot be decrypted"):
        secret_box.reveal(stored)

    monkeypatch.setattr(config, "DATABASE_SECRET_KEY_FILE", str(tmp_path / "missing.key"))
    with pytest.raises(secret_box.SecretKeyError, match="does not exist"):
        secret_box.encrypt("s3cret")
    assert "does not exist" in secret_box.check()

    rewrite(key_file, "# only a comment\n")
    monkeypatch.setattr(config, "DATABASE_SECRET_KEY_FILE", str(key_file))
    with pytest.raises(secret_box.SecretKeyError, match="has no key"):
        secret_box.encrypt("s3cret")
    rewrite(key_file, "not a key\n")
    with pytest.raises(secret_box.SecretKeyError, match="cannot be used"):
        secret_box.encrypt("s3cret")


def test_a_rotated_key_file_reads_the_old_secrets(key_file):
    old_key = key_file.read_text().split()[-1]
    stored = secret_box.encrypt("s3cret")
    rewrite(key_file, f"{fernet_key()}\n{old_key}\n")
    assert secret_box.reveal(stored) == "s3cret"
    rewrite(key_file, f"{key_file.read_text().split()[0]}\n")  # the old key removed
    with pytest.raises(secret_box.SecretKeyError):
        secret_box.reveal(stored)


def test_create_key_file_keeps_an_existing_one(tmp_path):
    path = tmp_path / "secret.key"
    assert secret_box.create_key_file(path) is True
    assert path.stat().st_mode & 0o777 == 0o640
    first = path.read_text()
    assert secret_box.create_key_file(path) is False
    assert path.read_text() == first


def test_delivery_fails_without_the_key_of_the_secret(key_file, monkeypatch, tmp_path):
    target = Target(id="t", name="hooks", type="webhook", url="https://hooks.test/in",
                    secret=secret_box.encrypt("s3cret"))
    assert channels._secret(target) == "s3cret"
    monkeypatch.setattr(config, "DATABASE_SECRET_KEY_FILE", str(tmp_path / "missing.key"))
    with pytest.raises(DeliveryError, match="does not exist"):
        channels._secret(target)


@requires_db
def test_secrets_stored_in_the_clear_are_encrypted_once(key_file):
    async def scenario():
        async with get_db() as db:
            db.add(NotificationTarget(name="plain", type="webhook", url="https://a.test", secret="s3cret"))
            db.add(NotificationTarget(name="none", type="webhook", url="https://b.test"))
            await db.commit()
            assert await secret_box.encrypt_stored(db) == 1
            assert await secret_box.encrypt_stored(db) == 0
            stored = (await db.execute(select(NotificationTarget.secret)
                                       .where(NotificationTarget.name == "plain"))).scalar_one()
        assert stored.startswith("enc:v1:") and secret_box.reveal(stored) == "s3cret"

        # rotation: a new first key, the secrets encrypted again with it, the old key removed
        old_key = key_file.read_text().split()[-1]
        new_key = fernet_key()
        rewrite(key_file, f"{new_key}\n{old_key}\n")
        async with get_db() as db:
            assert await secret_box.encrypt_stored(db, rotate=True) == 1
        rewrite(key_file, f"{new_key}\n")
        async with get_db() as db:
            stored = (await db.execute(select(NotificationTarget.secret)
                                       .where(NotificationTarget.name == "plain"))).scalar_one()
        assert secret_box.reveal(stored) == "s3cret"

    run_with_db(scenario)


@requires_db
def test_db_upgrade_encrypts_the_secrets_of_2_0(key_file, monkeypatch):
    async def scenario():
        async with get_db() as db:
            db.add(NotificationTarget(name="plain", type="webhook", url="https://a.test", secret="s3cret"))
            await db.commit()
        # the upgrade itself is tested in test_migrate.py; here only what comes after it
        monkeypatch.setattr("ovirt_autoscaling.db.migrate.migrate", lambda: None)
        assert await _in_thread(setup_tool.main, ["db", "upgrade"]) == 0
        async with get_db() as db:
            stored = (await db.execute(select(NotificationTarget.secret))).scalar_one()
        assert secret_box.reveal(stored) == "s3cret" and stored != "s3cret"

    run_with_db(scenario)


async def _in_thread(function, *args):
    """setup_tool runs its own event loop"""
    import asyncio

    return await asyncio.to_thread(function, *args)


@requires_db
def test_the_api_stores_secrets_encrypted_and_needs_the_key(key_file, monkeypatch, tmp_path):
    async def scenario(client, controller):
        resp = await client.post("/notification-targets", json=WEBHOOK)
        assert resp.status_code == 201, resp.text
        async with get_db() as db:
            stored = (await db.execute(select(NotificationTarget.secret))).scalar_one()
        assert stored.startswith("enc:v1:") and secret_box.reveal(stored) == "s3cret"

        monkeypatch.setattr(config, "DATABASE_SECRET_KEY_FILE", str(tmp_path / "missing.key"))
        resp = await client.post("/notification-targets", json={**WEBHOOK, "name": "other"})
        assert resp.status_code == 503 and "does not exist" in resp.json()["detail"]
        resp = await client.patch(f"/notification-targets/{(await client.get('/notification-targets')).json()[0]['id']}",
                                  json={"secret": "new"})
        assert resp.status_code == 503
        # without a secret no key is needed
        resp = await client.post("/notification-targets", json={**WEBHOOK, "name": "unsigned", "secret": None})
        assert resp.status_code == 201

    api(scenario, monkeypatch)
