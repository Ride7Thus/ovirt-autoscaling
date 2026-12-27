"""
The Kubernetes API of each group of nodes.

A group with kubernetes_node and no kubernetes_cluster_id uses the cluster of [KUBERNETES]; one
with a kubernetes_cluster_id uses that connection (/v2/kubernetes-clusters). Every place that
talks to the nodes of a group asks this registry for the client of the group's cluster, so the
groups of different clusters never reach each other's nodes.
"""
from dataclasses import dataclass

from ovirt_autoscaling.k8s import KubernetesClient, KubernetesError


@dataclass(frozen=True)
class NodeOf:
    """An instance is a node of this Kubernetes cluster (cluster_id None: the one of [KUBERNETES])"""
    cluster_id: str | None


def cluster_of(group) -> str | None:
    """The cluster id of a group of nodes (None: [KUBERNETES])"""
    cluster_id = getattr(group, "kubernetes_cluster_id", None)
    return str(cluster_id) if cluster_id else None


def node_of(group) -> NodeOf | None:
    """What a deletion needs to know of the group of an instance: whose node it is, if any"""
    if group is None or not group.kubernetes_node:
        return None
    return NodeOf(cluster_of(group))


class KubernetesClusters:
    def __init__(self, default: KubernetesClient | None = None):
        # the cluster of [KUBERNETES]
        self.default = default or KubernetesClient()

    async def client(self, cluster_id: str | None = None) -> KubernetesClient:
        """The client of a cluster; KubernetesError when it cannot be used now"""
        if cluster_id is None:
            return self.default
        raise KubernetesError(f"Kubernetes cluster {cluster_id} is not known")

    async def close(self) -> None:
        await self.default.close()
