"""
Secrets kept in the database: the secret of notification targets (and, from 2.1, the tokens of
Kubernetes clusters). They are encrypted with a key of the service host, so the database and
its backups (engine-backup) do not hold them in the clear.

The key file ([DATABASE] secret-key-file, default /etc/ovirt-autoscaling/secret.key, mode 0640,
group ovirt-autoscaling) holds one or more Fernet keys (AES-128-CBC with HMAC-SHA256), one per
line. The first one encrypts, every one decrypts. To rotate: put a new key first, run
`ovirt-autoscaling-setup secrets encrypt` (it encrypts every secret with the new key), then
remove the old line. Every instance of the service on one database needs the same file.
ovirt-autoscaling-prepare creates it at the first start; `ovirt-autoscaling-setup secrets key`
creates it elsewhere. Lose the file and the stored secrets have to be given again.

Stored form: 'enc:v1:<Fernet token>'. A value without the prefix was stored in the clear by
2.0: it is still read as it is, and encrypt_stored() (at every start of the service and in
`ovirt-autoscaling-setup db upgrade`) encrypts it in place.
"""
import logging
import os
from pathlib import Path

from ovirt_autoscaling import config

logger = logging.getLogger(__name__)

PREFIX = "enc:v1:"


class SecretKeyError(Exception):
    """No usable key: the file is missing or unreadable, or no key of it decrypts a secret"""


def key_file() -> Path:
    return Path(config.DATABASE_SECRET_KEY_FILE or config.CONF_DIR / "secret.key")


# (path, mtime, MultiFernet): read again when the file changes (a rotated key)
_cache: tuple | None = None


def _box():
    from cryptography.fernet import Fernet, MultiFernet

    global _cache
    path = key_file()
    try:
        mtime = path.stat().st_mtime_ns
        if _cache and _cache[0] == path and _cache[1] == mtime:
            return _cache[2]
        lines = [line.strip() for line in path.read_text(encoding="ascii").splitlines()]
        keys = [Fernet(line) for line in lines if line and not line.startswith("#")]
    except FileNotFoundError:
        raise SecretKeyError(f"No secret key: {path} does not exist (ovirt-autoscaling-setup secrets key)") from None
    except (OSError, ValueError) as e:
        raise SecretKeyError(f"The secret key file {path} cannot be used: {e}") from None
    if not keys:
        raise SecretKeyError(f"The secret key file {path} has no key")
    box = MultiFernet(keys)
    _cache = (path, mtime, box)
    return box


def is_encrypted(value: str | None) -> bool:
    return bool(value) and value.startswith(PREFIX)


def encrypt(value: str | None) -> str | None:
    """The stored form of a secret; None and '' stay as they are, an encrypted value too"""
    if not value or is_encrypted(value):
        return value
    return PREFIX + _box().encrypt(value.encode()).decode()


def reveal(value: str | None) -> str | None:
    """The secret of a stored value (one of 2.0 in the clear is returned as it is)"""
    from cryptography.fernet import InvalidToken

    if not is_encrypted(value):
        return value
    try:
        return _box().decrypt(value[len(PREFIX):].encode()).decode()
    except InvalidToken:
        raise SecretKeyError(f"A stored secret cannot be decrypted with the keys of {key_file()}: "
                             "a different key file? Give the secret again") from None


def check() -> str | None:
    """Why secrets cannot be encrypted now, or None"""
    try:
        _box()
    except SecretKeyError as e:
        return str(e)
    return None


def new_key() -> str:
    from cryptography.fernet import Fernet

    return Fernet.generate_key().decode()


def create_key_file(path: Path | None = None, gid: int | None = None) -> bool:
    """A new key file (0640, the group gid); False when it exists already"""
    path = path or key_file()
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o640)
    except FileExistsError:
        return False
    with os.fdopen(fd, "w", encoding="ascii") as f:
        f.write("# Fernet keys of the secrets in the database of ovirt-autoscaling, the first one encrypts.\n"
                "# Every instance of the service on the database needs this file; keep a copy with the backups.\n")
        f.write(new_key() + "\n")
    if gid is not None:
        os.chown(path, -1, gid)
    return True


def _columns():
    """(model, column name) of every encrypted column"""
    from ovirt_autoscaling.db.models import KubernetesCluster, NotificationTarget

    return [(NotificationTarget, "secret"), (KubernetesCluster, "token")]


async def encrypt_stored(db, rotate: bool = False) -> int:
    """
    Encrypt the secrets stored in the clear (rotate: also those encrypted with another key than
    the first one). Each row is updated only if its value is still the one read, so instances
    starting at the same time do not overwrite each other. Returns the number of rows changed.
    """
    from sqlalchemy import select, update

    changed = 0
    for model, name in _columns():
        column = getattr(model, name)
        rows = (await db.execute(select(model.id, column).where(column.is_not(None), column != ""))).all()
        for row_id, value in rows:
            if is_encrypted(value):
                if not rotate:
                    continue
                stored = PREFIX + _box().rotate(value[len(PREFIX):].encode()).decode()
            else:
                stored = encrypt(value)
            result = await db.execute(update(model).where(model.id == row_id, column == value)
                                      .values({name: stored}).execution_options(synchronize_session=False))
            changed += result.rowcount
    await db.commit()
    return changed


async def encrypt_database(rotate: bool = False) -> int:
    """encrypt_stored() on the database configured now ([DATABASE] url and schema)"""
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
    from sqlalchemy.pool import NullPool

    from ovirt_autoscaling.db.database import make_engine

    engine = make_engine(poolclass=NullPool)
    try:
        async with async_sessionmaker(bind=engine, class_=AsyncSession)() as db:
            return await encrypt_stored(db, rotate=rotate)
    finally:
        await engine.dispose()


async def encrypt_stored_at_start() -> None:
    """At the start of the service: encrypt what 2.0 stored in the clear; a problem is logged"""
    from ovirt_autoscaling.db.database import AsyncSessionLocal

    try:
        async with AsyncSessionLocal() as db:
            changed = await encrypt_stored(db)
    except SecretKeyError as e:
        logger.error(f"[secrets] Secrets in the database stay as they are: {e}")
        return
    except Exception as e:
        logger.error(f"[secrets] Encrypting the secrets in the database failed: {type(e).__name__}: {e}")
        return
    if changed:
        logger.info(f"[secrets] Encrypted {changed} secret(s) stored in the clear")
