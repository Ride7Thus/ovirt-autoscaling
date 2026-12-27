"""
The Kubernetes API of each group of nodes.

A group with kubernetes_node and no kubernetes_cluster_id uses the cluster of [KUBERNETES]; one
with a kubernetes_cluster_id uses that connection (/v2/kubernetes-clusters). Every place that
talks to the nodes of a group asks this registry for the client of the group's cluster, so the
groups of different clusters never reach each other's nodes.
"""
import logging
from dataclasses import dataclass

from sqlalchemy import select, update

from ovirt_autoscaling import secret_box
from ovirt_autoscaling.db import k8s_crud
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.db.models import KubernetesCluster
from ovirt_autoscaling.k8s import KubernetesClient, KubernetesError
from ovirt_autoscaling.secret_box import SecretKeyError

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class NodeOf:
    """An instance is a node of this Kubernetes cluster (cluster_id None: the one of [KUBERNETES])"""
    cluster_id: str | None


def cluster_of(group) -> str | None:
    """The cluster id of a group of nodes (None: [KUBERNETES])"""
    return str(group.kubernetes_cluster_id) if group.kubernetes_cluster_id else None


def node_of(group) -> NodeOf | None:
    """What a deletion needs to know of the group of an instance: whose node it is, if any"""
    if group is None or not group.kubernetes_node:
        return None
    return NodeOf(cluster_of(group))


def make_client(row, on_uid=None) -> KubernetesClient:
    """A client of a kubernetes_cluster row; SecretKeyError when its token cannot be read"""
    return KubernetesClient(url=row.api_url, token=secret_box.reveal(row.token) or "", ca_data=row.ca_data or "",
                            expected_uid=row.cluster_uid, name=row.name, on_uid=on_uid)


async def remember_uid(cluster_id, uid: str) -> str:
    """The UID seen at the first connection; returns the one stored (another may have been first)"""
    async with get_db() as db:
        await db.execute(update(KubernetesCluster)
                         .where(KubernetesCluster.id == cluster_id, KubernetesCluster.cluster_uid.is_(None))
                         .values(cluster_uid=uid, updated_at=KubernetesCluster.updated_at)
                         .execution_options(synchronize_session=False))
        await db.commit()
        stored = (await db.execute(select(KubernetesCluster.cluster_uid)
                                   .where(KubernetesCluster.id == cluster_id))).scalar()
    return stored or uid


async def record_mismatch(cluster_id, revision: int, reason: str) -> None:
    """A client met another cluster at the address: no request goes there until the connection changes"""
    async with get_db() as db:
        result = await db.execute(
            update(KubernetesCluster)
            .where(KubernetesCluster.id == cluster_id, KubernetesCluster.revision == revision,
                   KubernetesCluster.status != k8s_crud.MISMATCH)
            .values(status=k8s_crud.MISMATCH, status_reason=reason, updated_at=KubernetesCluster.updated_at)
            .execution_options(synchronize_session=False))
        await db.commit()
    if result.rowcount:
        logger.error(f"[k8s] {reason}")


class KubernetesClusters:
    def __init__(self, default: KubernetesClient | None = None, factory=make_client):
        # the cluster of [KUBERNETES]
        self.default = default or KubernetesClient()
        # factory(row, on_uid=...): the client of a kubernetes_cluster row
        self.factory = factory
        # cluster id -> (revision, client)
        self._clients: dict[str, tuple[int, KubernetesClient]] = {}

    async def client(self, cluster_id: str | None = None) -> KubernetesClient:
        """The client of a cluster; KubernetesError when it cannot be used now"""
        if cluster_id is None:
            return self.default
        cluster_id = str(cluster_id)
        async with get_db() as db:
            row = await k8s_crud.get_cluster(db, cluster_id)
        if row is None:
            await self._drop(cluster_id)
            raise KubernetesError(f"Kubernetes cluster {cluster_id} does not exist")
        if row.status in k8s_crud.BLOCKING:
            raise KubernetesError(f"Kubernetes cluster {row.name} is {row.status}: {row.status_reason or ''}".rstrip())
        cached = self._clients.get(cluster_id)
        if cached is not None and cached[0] == row.revision:
            if not cached[1].mismatch:
                return cached[1]
            # met another cluster: blocked until a check finds the right one again (a new
            # client then checks the UID once more before its first request)
            await self._drop(cluster_id)
            await record_mismatch(cluster_id, row.revision, cached[1].mismatch)
            raise KubernetesError(cached[1].mismatch)
        try:
            client = self.factory(row, on_uid=lambda uid, cluster_id=cluster_id: remember_uid(cluster_id, uid))
        except SecretKeyError as e:
            raise KubernetesError(f"Kubernetes cluster {row.name}: {e}") from e
        await self._drop(cluster_id)
        self._clients[cluster_id] = (row.revision, client)
        return client

    async def _drop(self, cluster_id: str) -> None:
        cached = self._clients.pop(cluster_id, None)
        if cached is not None:
            # the requests under way end with the old connection
            await cached[1].retire()

    async def close(self) -> None:
        await self.default.close()
        for cluster_id in list(self._clients):
            await self._drop(cluster_id)
