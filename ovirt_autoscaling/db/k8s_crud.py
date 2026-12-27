"""Connections to Kubernetes clusters (kubernetes_cluster) and the groups that use them"""
import base64
import binascii
import json
from datetime import datetime, timezone
from urllib.parse import urlsplit

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ovirt_autoscaling import secret_box
from ovirt_autoscaling.db.crud import Conflict
from ovirt_autoscaling.db.models import AutoScalingGroup, KubernetesCluster

PENDING = "Pending"
READY = "Ready"
UNREACHABLE = "Unreachable"
UNAUTHORIZED = "Unauthorized"
FORBIDDEN = "Forbidden"
MISMATCH = "Mismatch"
STATUSES = (PENDING, READY, UNREACHABLE, UNAUTHORIZED, FORBIDDEN, MISMATCH)
# no request is sent to a cluster in these
BLOCKING = (PENDING, MISMATCH)
NO_TOKEN = "No token"
NOT_CHECKED = "Not checked yet"

FIELDS = ("name", "description", "api_url", "ca_data")
# a change of these makes new clients (revision + 1)
CONNECTION = ("api_url", "ca_data", "token")


def check_api_url(url: str) -> str:
    """https://host[:port], no path, query or user; returned without a trailing slash"""
    parts = urlsplit(url or "")
    if parts.scheme != "https" or not parts.hostname:
        raise ValueError("api_url must be an https:// URL")
    if parts.path not in ("", "/") or parts.query or parts.fragment or parts.username or parts.password:
        raise ValueError("api_url must be https://host[:port] without path, query or credentials")
    try:
        parts.port
    except ValueError:
        raise ValueError("api_url has an invalid port") from None
    return url.rstrip("/")


def check_ca_data(ca_data: str | None) -> str | None:
    """base64 of PEM certificates, as certificate-authority-data of a kubeconfig"""
    if not ca_data:
        return None
    try:
        pem = base64.b64decode(ca_data, validate=True).decode("ascii")
    except (binascii.Error, ValueError):
        raise ValueError("ca_data must be base64 of PEM certificates") from None
    if "-----BEGIN CERTIFICATE-----" not in pem:
        raise ValueError("ca_data must be base64 of PEM certificates")
    return ca_data


def token_expires_at(token: str | None) -> datetime | None:
    """exp of a JWT (the signature is not checked: this is only shown); None: no JWT or no exp"""
    if not token:
        return None
    parts = token.split(".")
    if len(parts) != 3:
        return None
    try:
        payload = json.loads(base64.urlsafe_b64decode(parts[1] + "=" * (-len(parts[1]) % 4)))
        exp = payload.get("exp") if isinstance(payload, dict) else None
        return datetime.fromtimestamp(int(exp), timezone.utc) if exp is not None else None
    except (ValueError, TypeError, OverflowError, binascii.Error):
        return None


async def list_clusters(db: AsyncSession) -> list[KubernetesCluster]:
    return (await db.execute(select(KubernetesCluster).order_by(KubernetesCluster.name))).scalars().all()


async def get_cluster(db: AsyncSession, cluster_id) -> KubernetesCluster | None:
    return (await db.execute(select(KubernetesCluster).where(KubernetesCluster.id == cluster_id))).scalars().first()


async def cluster_users(db: AsyncSession, cluster_id) -> list[str]:
    """Names of the groups (deleted ones too, until they are gone) on the cluster"""
    return (await db.execute(
        select(AutoScalingGroup.name).where(AutoScalingGroup.kubernetes_cluster_id == cluster_id)
        .order_by(AutoScalingGroup.name)
    )).scalars().all()


async def _commit_unique(db: AsyncSession, name: str) -> None:
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise Conflict(f"A Kubernetes cluster named {name} exists") from None


async def _check_name(db: AsyncSession, name: str, own_id=None) -> None:
    query = select(KubernetesCluster.id).where(KubernetesCluster.name == name)
    if own_id is not None:
        query = query.where(KubernetesCluster.id != own_id)
    if (await db.execute(query)).first():
        raise Conflict(f"A Kubernetes cluster named {name} exists")


async def create_cluster(db: AsyncSession, data: dict) -> KubernetesCluster:
    """data: name, description, api_url, ca_data, token (checked by the API)"""
    await _check_name(db, data["name"])
    cluster = KubernetesCluster(**{key: data.get(key) for key in FIELDS})
    cluster.token = secret_box.encrypt(data.get("token")) or None
    cluster.status, cluster.status_reason = (READY, NOT_CHECKED) if cluster.token else (PENDING, NO_TOKEN)
    cluster.revision = 1
    db.add(cluster)
    await _commit_unique(db, data["name"])
    await db.refresh(cluster)
    return cluster


async def update_cluster(db: AsyncSession, cluster_id, changes: dict) -> KubernetesCluster | None:
    """changes: the fields given; token missing keeps it, '' removes it (back to Pending)"""
    cluster = await get_cluster(db, cluster_id)
    if cluster is None:
        return None
    if "name" in changes:
        await _check_name(db, changes["name"], own_id=cluster.id)
    connection_changed = False
    for key in FIELDS:
        if key in changes and getattr(cluster, key) != changes[key]:
            setattr(cluster, key, changes[key])
            connection_changed |= key in CONNECTION
    if changes.get("token") is not None:
        cluster.token = secret_box.encrypt(changes["token"]) or None
        connection_changed = True
    if connection_changed:
        cluster.revision = (cluster.revision or 0) + 1
        # a new connection is checked again; the states but Pending and Mismatch are
        # informational, so requests are tried until the check says otherwise
        cluster.status, cluster.status_reason = (READY, NOT_CHECKED) if cluster.token else (PENDING, NO_TOKEN)
        cluster.checked_at = None
    await _commit_unique(db, cluster.name)
    await db.refresh(cluster)
    return cluster


async def delete_cluster(db: AsyncSession, cluster_id) -> bool | None:
    """None: no such cluster; Conflict while a group (deleted ones too) uses it"""
    cluster = await get_cluster(db, cluster_id)
    if cluster is None:
        return None
    users = await cluster_users(db, cluster_id)
    if users:
        raise Conflict(f"The Kubernetes cluster is used by the group(s) {', '.join(users)}")
    await db.delete(cluster)
    await db.commit()
    return True


async def record_check(db: AsyncSession, cluster_id, revision: int, result: dict, now: datetime) -> dict | None:
    """
    Store the result of a check (status, reason, version; the UID of kube-system the first
    time). The row keeps its updated_at, and a check of an older revision (the connection
    changed meanwhile) is dropped. Returns the previous {status, status_reason}, or None.
    """
    previous = (await db.execute(
        select(KubernetesCluster.status, KubernetesCluster.status_reason, KubernetesCluster.cluster_uid,
               KubernetesCluster.token)
        .where(KubernetesCluster.id == cluster_id, KubernetesCluster.revision == revision)
    )).first()
    if previous is None or not previous.token:
        return None
    values = {"status": result["status"], "status_reason": result.get("status_reason"),
              "checked_at": now, "updated_at": KubernetesCluster.updated_at}
    if result.get("kubernetes_version"):
        values["kubernetes_version"] = result["kubernetes_version"]
    if previous.cluster_uid is None and result.get("cluster_uid") and result["status"] in (READY, FORBIDDEN):
        values["cluster_uid"] = result["cluster_uid"]
    await db.execute(update(KubernetesCluster)
                     .where(KubernetesCluster.id == cluster_id, KubernetesCluster.revision == revision)
                     .values(values).execution_options(synchronize_session=False))
    await db.commit()
    return {"status": previous.status, "status_reason": previous.status_reason}
