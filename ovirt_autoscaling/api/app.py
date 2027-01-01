"""
The API v2 and the controller in one process.

Every /v2 path but POST /v2/tokens needs an SSO token of the engine, as
'Authorization: Bearer <token>' or 'X-Auth-Token: <token>', of a user the [AUTH] auth-plugin
allows. /healthz and /metrics are open (probes, Prometheus); /metrics asks for the token of
[API] metrics-token when it is set.
"""
import inspect
import logging
import secrets
import uuid
from collections import Counter
from contextlib import asynccontextmanager
from typing import Optional
from urllib.parse import urlsplit

import ovirtsdk4 as sdk
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Path, Query, Request, Response, Security, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import PlainTextResponse
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials, HTTPBearer
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ovirt_autoscaling import __version__, config, lifecycle, metadata
from ovirt_autoscaling.affinity import affinity_name
from ovirt_autoscaling.api.schemas import (
    Activity,
    ClusterProfile,
    ClusterProfileCreate,
    ClusterProfileUpdate,
    DesiredCapacity,
    DetachInstance,
    EnterStandby,
    Error,
    Group,
    GroupAffinityGroup,
    GroupCreate,
    GroupNotification,
    GroupNotificationPut,
    GroupUpdate,
    GroupVnicProfile,
    Info,
    Instance,
    InstanceHealth,
    InstanceLifecycleActionHeartbeat,
    InstanceLifecycleActionResult,
    InstanceMetadata,
    InstanceProtection,
    InstanceRefresh,
    InstanceRefreshCreate,
    LaunchTemplate,
    LaunchTemplateCreate,
    LaunchTemplateUpdate,
    LaunchTemplateVersion,
    LaunchTemplateVersionCreate,
    LifecycleAction,
    LifecycleActionResult,
    LifecycleHook,
    LifecycleHookCreate,
    LifecycleHookUpdate,
    LoadBalancerAttachment,
    LoadBalancerAttachmentCreate,
    LoadBalancerAttachmentUpdate,
    LoadBalancerMember,
    NotificationTarget,
    NotificationTargetBase,
    NotificationTargetCreate,
    NotificationTargetUpdate,
    NotificationTestResult,
    Policy,
    PolicyCreate,
    PolicyUpdate,
    ResumeProcesses,
    SuspendProcesses,
    Token,
    TokenRequest,
)
from ovirt_autoscaling.auth import AuthError, Forbidden, Unauthorized
from ovirt_autoscaling.auth.authenticator import Authenticator, make_reader_plugin
from ovirt_autoscaling.controller.scaling import DRAIN, IMMEDIATE, ScalingController, unhealthy_event
from ovirt_autoscaling.db import affinity_crud, crud, lb_crud, metadata_crud, network_crud, refresh_crud
from ovirt_autoscaling.db import lifecycle_crud as lc
from ovirt_autoscaling.db.crud import Conflict
from ovirt_autoscaling.db.database import get_session
from ovirt_autoscaling.db.models import ClusterConfigurationProfile, Instance as InstanceRow
from ovirt_autoscaling.db.schemas import (
    DEFAULT_VERSION,
    LATEST_VERSION,
    InstanceMaintenancePolicy,
    LaunchTemplateData,
    RefreshPreferences,
    check_min_max,
)
from ovirt_autoscaling.launch import InvalidVersion, LaunchSpec, check_naming_template, check_version
from ovirt_autoscaling.lb import ProviderError
from ovirt_autoscaling.networks import MARKER, owner, profile_name
from ovirt_autoscaling.notifications import DeliveryError, Target, messages
from ovirt_autoscaling.secret_box import SecretKeyError, encrypt_stored_at_start

logging.basicConfig(
    level=config.LOG_LEVEL,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)

controller = ScalingController()
authenticator = Authenticator()
# Readers of instance metadata ([AUTH] metadata-reader-role-id): the engine client of the users'
metadata_readers = Authenticator(factory=lambda: make_reader_plugin(authenticator.plugin.engine),
                                 owns_engine=False, purpose="read the metadata of instances")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # secrets 2.0 stored in the clear
    await encrypt_stored_at_start()
    controller.start()
    logger.info("ScalingController background task started")
    try:
        yield
    finally:
        await controller.stop()
        await authenticator.close()


app = FastAPI(
    title="oVirt Autoscaling API",
    version=__version__,
    description=inspect.cleandoc(__doc__),
    lifespan=lifespan,
    # operationId = the function name (list_groups, set_desired_capacity, ...) for generated clients
    generate_unique_id_function=lambda route: route.name,
)


# ---- Authorization ----

bearer = HTTPBearer(auto_error=False, description="SSO token of the engine (POST /v2/tokens, or the WebAdmin session)")
x_auth_token = APIKeyHeader(name="X-Auth-Token", auto_error=False,
                            description="SSO token of the engine; on /v2/instances/{vm_id}/metadata and "
                            "complete-lifecycle-action / record-lifecycle-action-heartbeat also the instance "
                            "token of that VM")


def http_error(error: AuthError) -> HTTPException:
    headers = {"WWW-Authenticate": "Bearer"} if isinstance(error, Unauthorized) else None
    return HTTPException(status_code=error.status, detail=str(error), headers=headers)


async def authenticated(
    credentials: Optional[HTTPAuthorizationCredentials] = Security(bearer),
    header_token: Optional[str] = Security(x_auth_token),
) -> None:
    token = header_token or (credentials.credentials if credentials else None)
    if not token:
        raise http_error(Unauthorized("An SSO token of the engine is required"))
    try:
        await authenticator.validate(token)
    except AuthError as e:
        raise http_error(e)


async def authorize_for_instance(vm_id: uuid.UUID, token: str | None, db: AsyncSession, readers: bool) -> None:
    """
    The instance itself (its instance token), a user of the API, or with readers a reader of
    metadata ([AUTH] metadata-reader-role-id). The token of another instance is refused (403)
    without asking the SSO.
    """
    if not token:
        raise http_error(Unauthorized("An SSO token of the engine or the instance token is required"))
    owner = await metadata_crud.token_owner(db, token)
    if owner is not None:
        if owner == vm_id:
            return
        raise http_error(Forbidden("The token of another instance"))
    # readers first: their check is remembered, a failed one of the users never is
    if readers and config.AUTH_METADATA_READER_ROLE_ID:
        try:
            await metadata_readers.validate(token)
            return
        except Forbidden:
            pass
        except AuthError as e:
            raise http_error(e)
    try:
        await authenticator.validate(token)
    except AuthError as e:
        raise http_error(e)


async def instance_or_user(
    vm_id: uuid.UUID,
    db: AsyncSession = Depends(get_session),
    credentials: Optional[HTTPAuthorizationCredentials] = Security(bearer),
    header_token: Optional[str] = Security(x_auth_token),
) -> None:
    """The instance {vm_id} itself (its instance token) or a user of the API"""
    await authorize_for_instance(vm_id, header_token or (credentials.credentials if credentials else None), db,
                                 readers=False)


async def instance_reader_or_user(
    vm_id: uuid.UUID,
    db: AsyncSession = Depends(get_session),
    credentials: Optional[HTTPAuthorizationCredentials] = Security(bearer),
    header_token: Optional[str] = Security(x_auth_token),
) -> None:
    """Also a reader of metadata ([AUTH] metadata-reader-role-id)"""
    await authorize_for_instance(vm_id, header_token or (credentials.credentials if credentials else None), db,
                                 readers=True)


public = APIRouter(prefix="/v2", tags=["auth"])
v2 = APIRouter(prefix="/v2", dependencies=[Depends(authenticated)])

def error(description: str) -> dict:
    """An error answer in the contract: every one has the body Error"""
    return {"model": Error, "description": description}


# The answers every /v2 operation may give. 422 replaces FastAPI's HTTPValidationError: the
# handlers also answer 422 with a message (e.g. min_size > max_size), not only with a list.
ERRORS = {
    401: error("No token, or the engine does not accept it"),
    403: error("The user is not allowed to manage autoscaling"),
    422: error("The request is outside the schema (detail: the list of problems), "
               "or a value is not allowed (detail: the message)"),
    502: error("The engine is not reachable"),
    504: error("The engine did not answer in time"),
}
NOT_FOUND = {404: error("No such object")}


@public.post("/tokens", response_model=Token, status_code=status.HTTP_201_CREATED, responses=ERRORS)
async def create_token(payload: TokenRequest):
    """An SSO token of the engine for a user name and password (for clients outside WebAdmin)"""
    try:
        return await authenticator.create_token(payload.username, payload.password)
    except AuthError as e:
        raise http_error(e)


# ---- Health ----

@app.get("/healthz", tags=["service"])
async def healthz(response: Response):
    health = controller.health()
    if not health["healthy"]:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return health


async def metrics_reader(request: Request) -> None:
    """Not in the contract as a security scheme: the token is asked for only when it is set"""
    expected = config.API_METRICS_TOKEN
    if not expected:
        return
    credentials = await bearer(request)
    if not secrets.compare_digest((credentials.credentials if credentials else "").encode(), expected.encode()):
        raise http_error(Unauthorized("The metrics need the token of [API] metrics-token"))


@app.get("/metrics", response_class=PlainTextResponse, tags=["service"], dependencies=[Depends(metrics_reader)],
         # spelled out: with a model it would get the text/plain of the metrics
         responses={401: {"description": "[API] metrics-token is set and the request does not have it",
                          "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Error"}}}}})
async def metrics():
    """Metrics of the service for Prometheus (docs/monitoring.md)"""
    return PlainTextResponse(controller.render_metrics(), media_type="text/plain; version=0.0.4")


@v2.get("/info", response_model=Info, tags=["service"])
async def get_info():
    health = controller.health()
    return Info(
        version=__version__,
        metrics_source=controller.metrics.source.name,
        min_evaluation_period=controller.metrics.source.min_evaluation_period,
        auth_plugin=config.AUTH_PLUGIN,
        engine_user=config.OVIRT_USERNAME,
        controller={"healthy": health["healthy"], "leader": health["leader"]},
    )


# ---- Groups ----

def not_found(what: str) -> HTTPException:
    return HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"{what} not found")


async def existing_group(db: AsyncSession, group_id: uuid.UUID):
    group = await crud.get_autoscaling_group(db, group_id)
    if not group:
        raise not_found("Group")
    return group


def unprocessable(detail: str) -> HTTPException:
    return HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=detail)


async def check_profile(db: AsyncSession, profile_id: uuid.UUID) -> None:
    if not await crud.get_cluster_configuration_profile(db, profile_id):
        raise unprocessable(f"Cluster profile {profile_id} does not exist")


async def check_launch(db: AsyncSession, template_id: uuid.UUID, ref: str, naming_template: str) -> None:
    """The launch template version a group launches exists and can name its VMs"""
    template = await crud.get_launch_template(db, template_id)
    if template is None:
        raise unprocessable(f"Launch template {template_id} does not exist")
    version = await crud.get_launch_template_version(db, template_id, crud.version_number(template, ref))
    if version is None:
        raise unprocessable(f"Launch template {template.name} has no version {ref}")
    try:
        check_naming_template(version.init_kind, naming_template)
    except InvalidVersion as e:
        raise unprocessable(str(e))


async def check_networks(db: AsyncSession, interfaces: list, template_id, ref: str, group_name: str,
                         group_id=None) -> None:
    """
    The networks of the NICs of a group (network_interfaces) are attached to the cluster its
    VMs are launched in; security groups need an external network with port security at
    ovirt-provider-ovn, which has them; the name asg-<group>-<nic> is free on the network
    (or the group's own profile has it). 422, 409 for a taken name, 502 / 504 when the engine
    or the provider cannot be asked.
    """
    if not interfaces:
        return
    template = await crud.get_launch_template(db, template_id)
    version = await crud.get_launch_template_version(db, template_id, crud.version_number(template, ref))
    await db.commit()  # do not hold the connection during the engine calls
    cluster_id = version.cluster_id or (await engine_check(controller.ovirt.get_template_specs(
        version.template_id)))["cluster_id"]
    client = controller.lb.client
    for interface in interfaces:
        nic = interface["nic"]
        info = await engine_check(controller.ovirt.network_info(interface["network_id"], cluster_id))
        if info is None:
            raise unprocessable(f"{nic}: network {interface['network_id']} does not exist")
        if not info["attached"]:
            raise unprocessable(f"{nic}: network {info['name']} is not attached to the cluster {cluster_id} "
                                f"the VMs are launched in")
        name = profile_name(group_name, group_id, nic)
        taken = await engine_check(controller.ovirt.find_vnic_profile(interface["network_id"], name))
        if taken is not None and (group_id is None or taken["description"] != owner(group_id)):
            raise HTTPException(status_code=status.HTTP_409_CONFLICT,
                                detail=f"{nic}: network {info['name']} has a vNIC profile {name} that is not the "
                                       f"group's: rename it, or the group")
        groups = interface.get("security_group_ids")
        if not groups:
            continue
        if not info["external"]:
            raise unprocessable(f"{nic}: security groups need an external network of ovirt-provider-ovn, "
                                f"{info['name']} is not")
        if not client.configured:
            raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY,
                                detail="Security groups need ovirt-provider-ovn: see [LOAD_BALANCING]")
        networks = await provider(client.networks_named(info["name"]))
        if len(networks) != 1:
            raise unprocessable(f"{nic}: ovirt-provider-ovn has {len(networks)} networks named {info['name']}, "
                                f"one is needed to check the security groups")
        if not networks[0].get("port_security_enabled"):
            raise unprocessable(f"{nic}: network {info['name']} has no port security at ovirt-provider-ovn: "
                                f"security groups do not apply on it")
        for security_group_id in groups:
            await provider(client.get_security_group(security_group_id), f"Security group {security_group_id}")


async def check_affinity(db: AsyncSession, affinity: dict | None, template_id, ref: str, group_name: str,
                         max_size: int, group_id=None) -> list[str]:
    """
    The existing affinity groups of a group are in the cluster its VMs are launched in; the name
    of the one the service makes is free, or the group's own has it. 422, 409 for a taken name,
    502 / 504 when the engine cannot be asked. Returns warnings: a hard rule to run the VMs on
    different hosts, and fewer hosts than VMs.
    """
    if not affinity:
        return []
    template = await crud.get_launch_template(db, template_id)
    version = await crud.get_launch_template_version(db, template_id, crud.version_number(template, ref))
    await db.commit()  # do not hold the connection during the engine calls
    cluster_id = version.cluster_id or (await engine_check(controller.ovirt.get_template_specs(
        version.template_id)))["cluster_id"]
    spread = []  # names of the hard "on different hosts" rules
    if affinity.get("rule"):
        name = affinity_name(group_name, group_id or "new")
        taken = await engine_check(controller.ovirt.find_affinity_group(name))
        if taken is not None and (group_id is None or taken["description"] != owner(group_id)):
            raise HTTPException(status_code=status.HTTP_409_CONFLICT,
                                detail=f"The engine has an affinity group {name} that is not the group's: rename it, "
                                       f"or the group")
        if affinity["rule"] == "spread" and affinity.get("enforcing"):
            spread.append(name)
    for affinity_group_id in affinity.get("affinity_group_ids") or []:
        found = await engine_check(controller.ovirt.get_affinity_group(cluster_id, affinity_group_id, members=False))
        if found is None:
            raise unprocessable(f"The cluster {cluster_id} the VMs are launched in has no affinity group "
                                f"{affinity_group_id}")
        if found["description"].startswith(MARKER):
            # the service takes every other VM out of it
            raise unprocessable(f"Affinity group {found['name']} is the one the service keeps for an autoscaling "
                                f"group: only the VMs of that group may be in it")
        if found["positive"] is False and found["enforcing"]:
            spread.append(found["name"])
    if not spread:
        return []
    hosts = await engine_check(controller.ovirt.cluster_hosts(cluster_id))
    if hosts >= max_size:
        return []
    return [f"Affinity group {', '.join(spread)} runs every VM on a host of its own, and the cluster has {hosts} "
            f"host(s) for a max_size of {max_size}: the VMs beyond {hosts} wait until a host is free"]


@v2.get("/groups", response_model=list[Group], tags=["groups"])
async def list_groups(db: AsyncSession = Depends(get_session)):
    return await crud.list_autoscaling_groups(db)


@v2.post("/groups", response_model=Group, status_code=status.HTTP_201_CREATED, tags=["groups"],
         responses={409: error("An autoscaling group has the name (also one being deleted), a vNIC profile "
                               "of its name is on a network of the group, or the engine has an affinity group "
                               "of its name"),
                    502: error("The engine or ovirt-provider-ovn could not be asked")})
async def create_group(payload: GroupCreate, db: AsyncSession = Depends(get_session)):
    """The name is unique: a repeated request gets 409 instead of making a second group"""
    await check_profile(db, payload.cluster_configuration_profile_id)
    await check_launch(db, payload.launch_template_id, payload.launch_template_version, payload.naming_template)
    await check_networks(db, payload.model_dump(mode="json")["network_interfaces"], payload.launch_template_id,
                         payload.launch_template_version, payload.name)
    warnings = await check_affinity(db, payload.model_dump(mode="json")["affinity"], payload.launch_template_id,
                                    payload.launch_template_version, payload.name, payload.max_size)
    try:
        group = await crud.create_autoscaling_group(db, payload.model_dump())
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    return Group.model_validate(group).model_copy(update={"warnings": warnings})


@v2.get("/groups/{group_id}", response_model=Group, tags=["groups"], responses=NOT_FOUND)
async def get_group(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    return await existing_group(db, group_id)


@v2.patch("/groups/{group_id}", response_model=Group, tags=["groups"],
           responses={**NOT_FOUND, 409: error("Another autoscaling group has the name (nothing changes), or the "
                                              "launch template cannot change while an instance refresh has not ended")})
async def update_group(group_id: uuid.UUID, payload: GroupUpdate, db: AsyncSession = Depends(get_session)):
    current = await existing_group(db, group_id)
    data = {key: value for key, value in payload.model_dump(exclude_unset=True).items() if value is not None}
    if "instance_maintenance_policy" in payload.model_fields_set:
        # null removes the policy
        data["instance_maintenance_policy"] = data.get("instance_maintenance_policy")
    if "max_instance_lifetime" in payload.model_fields_set:
        data["max_instance_lifetime"] = data.get("max_instance_lifetime") or None  # 0 or null: no limit
    if "affinity" in payload.model_fields_set:
        data["affinity"] = payload.model_dump(mode="json")["affinity"]  # null: none
    if (data.keys() & {"launch_template_id", "launch_template_version"}
            and await refresh_crud.active_refresh(db, group_id) is not None):
        raise HTTPException(status_code=status.HTTP_409_CONFLICT,
                            detail="The group has an instance refresh that has not ended: its launch template "
                                   "cannot change until it ends (cancel or roll it back)")
    try:
        check_min_max(data.get("min_size", current.min_size), data.get("max_size", current.max_size))
    except ValueError as e:
        raise unprocessable(str(e))
    if "cluster_configuration_profile_id" in data:
        await check_profile(db, data["cluster_configuration_profile_id"])
    if data.keys() & {"launch_template_id", "launch_template_version", "naming_template"}:
        await check_launch(
            db,
            data.get("launch_template_id", current.launch_template_id),
            data.get("launch_template_version", current.launch_template_version),
            data.get("naming_template", current.naming_template),
        )
    if data.keys() & {"network_interfaces", "name", "launch_template_id", "launch_template_version"}:
        interfaces = (payload.model_dump(mode="json")["network_interfaces"] if "network_interfaces" in data
                      else current.network_interfaces)
        await check_networks(db, interfaces or [], data.get("launch_template_id", current.launch_template_id),
                             data.get("launch_template_version", current.launch_template_version),
                             data.get("name", current.name), group_id)
    warnings = []
    checked = data.keys() & {"affinity", "name", "launch_template_id", "launch_template_version"}
    if checked or "max_size" in data:
        try:
            warnings = await check_affinity(
                db, data["affinity"] if "affinity" in data else current.affinity,
                data.get("launch_template_id", current.launch_template_id),
                data.get("launch_template_version", current.launch_template_version),
                data.get("name", current.name), data.get("max_size", current.max_size), group_id)
        except HTTPException:
            if checked:
                raise
            # a new size alone needs no engine: only its warning is lost
    try:
        group = await crud.update_autoscaling_group(db, group_id, data)
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    return Group.model_validate(group).model_copy(update={"warnings": warnings})


@v2.get("/groups/{group_id}/affinity-groups", response_model=list[GroupAffinityGroup], tags=["groups"],
        responses=NOT_FOUND)
async def list_group_affinity_groups(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """
    The affinity groups the service keeps for the group (affinity with a rule): the current one,
    and those of a former cluster VMs are still in. Existing ones the group uses are not listed
    """
    group = await crud.get_autoscaling_group(db, group_id, with_instances=True)
    if group is None:
        raise not_found("Group")
    counts = Counter(str(i) for inst in group.instances for i in inst.affinity_group_ids or [])
    return [GroupAffinityGroup.model_validate(row).model_copy(
                update={"instances": counts.get(str(row.affinity_group_id), 0)})
            for row in await affinity_crud.group_rows(db, group_id)]


@v2.get("/groups/{group_id}/vnic-profiles", response_model=list[GroupVnicProfile], tags=["groups"],
        responses=NOT_FOUND)
async def list_group_vnic_profiles(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """
    The vNIC profiles the service keeps for the NICs of the group (network_interfaces): the
    current ones, and those of a former network or NIC still used by VMs
    """
    group = await crud.get_autoscaling_group(db, group_id, with_instances=True)
    if group is None:
        raise not_found("Group")
    counts: dict[str, int] = {}
    for inst in group.instances:
        for profile_id in (inst.vnic_profile_ids or {}).values():
            counts[str(profile_id)] = counts.get(str(profile_id), 0) + 1
    return [GroupVnicProfile.model_validate(row).model_copy(
                update={"instances": counts.get(str(row.vnic_profile_id), 0)})
            for row in await network_crud.group_profiles(db, group_id)]


@v2.delete("/groups/{group_id}", response_model=Group, status_code=status.HTTP_202_ACCEPTED, tags=["groups"],
           responses=NOT_FOUND)
async def delete_group(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """
    The group is marked for deletion; the controller deletes its VMs, then the group. An
    instance refresh that has not ended is cancelled.
    """
    group = await crud.mark_autoscaling_group_for_deletion(db, group_id)
    if not group:
        raise not_found("Group")
    refresh = await refresh_crud.active_refresh(db, group_id)
    if refresh is not None:
        await refresh_crud.finish_refresh(db, refresh.id, lifecycle.REFRESH_CANCELLED, "The group is being deleted",
                                          controller.clock())
        await db.refresh(group)
    return group


@v2.post("/groups/{group_id}/set-desired-capacity", response_model=Group, tags=["groups"],
         responses={**NOT_FOUND, 409: error("Group being deleted, or in its cooldown with honor_cooldown")})
async def set_desired_capacity(group_id: uuid.UUID, payload: DesiredCapacity, db: AsyncSession = Depends(get_session)):
    """
    Set desired_capacity, like AWS SetDesiredCapacity: the active controller creates or
    drains instances to match. In the 'metrics' scaling mode the policies may change it again.

    - 422: outside [min_size, max_size]
    - 409: the group is being deleted, or honor_cooldown=true and the group is in its
      scaling cooldown in the direction of the change
    """
    try:
        group = await crud.set_desired_capacity(db, group_id, payload.desired_capacity, payload.honor_cooldown)
    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(e))
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if not group:
        raise not_found("Group")
    return group


async def change_processes(db: AsyncSession, group_id: uuid.UUID, suspend: bool, processes: list[str],
                           reason: str | None = None):
    try:
        group, changed = await crud.change_processes(db, group_id, suspend=suspend, processes=processes, reason=reason)
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if not group:
        raise not_found("Group")
    if changed:
        what = f"{', '.join(changed)} {'suspended' if suspend else 'resumed'}"
        logger.info(f"[{group.name}] {what} via the API")
        controller.notifier.send_info(f"[{group.name}] {what} via the API" + (f": {reason}" if reason else ""))
    return group


@v2.post("/groups/{group_id}/suspend-processes", response_model=Group, tags=["groups"],
         responses={**NOT_FOUND, 409: error("The group is being deleted")})
async def suspend_processes(group_id: uuid.UUID, payload: SuspendProcesses, db: AsyncSession = Depends(get_session)):
    """
    Like AWS SuspendProcesses, for the processes

    - `ReplaceUnhealthy`: unhealthy instances stay in service. One a health check marked is
      healthy again once its checks are good; the mark of set-health stays. A replacement that
      has started goes on, except one that waits for a host: it is cancelled.
    - `HealthCheck`: the instances are not checked; only set-health changes their health.

    Everything else goes on: the removal of an instance via the API and the launch of another
    one for it, scaling, instance refresh (of the unhealthy instances too), the removal of the
    group. Only the maximum instance lifetime waits while an unhealthy instance is kept. A
    process suspended already stays so; a reason given replaces the former one.
    """
    return await change_processes(db, group_id, True, payload.processes, payload.reason)


@v2.post("/groups/{group_id}/resume-processes", response_model=Group, tags=["groups"],
         responses={**NOT_FOUND, 409: error("The group is being deleted")})
async def resume_processes(group_id: uuid.UUID, payload: ResumeProcesses, db: AsyncSession = Depends(get_session)):
    """
    Like AWS ResumeProcesses. After ReplaceUnhealthy the instances are checked first, and only
    those still unhealthy are replaced, by the instance maintenance policy of the group.
    """
    return await change_processes(db, group_id, False, payload.processes)


@v2.get("/groups/{group_id}/instances", response_model=list[Instance], tags=["groups", "instances"],
        responses=NOT_FOUND)
async def list_group_instances(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    await existing_group(db, group_id)
    return await crud.get_instances_by_group(db, group_id)


# ---- Scaling policies ----

def check_policy_window(metric_name: str, evaluation_period: int) -> None:
    """The metrics source needs a window of a few samples (DWH samples about once a minute)"""
    minimum = controller.metrics.source.min_evaluation_period
    if evaluation_period < minimum:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"evaluation_period must be at least {minimum} minutes with the "
                   f"{controller.metrics.source.name} metrics source",
        )


@v2.get("/groups/{group_id}/policies", response_model=list[Policy], tags=["policies"], responses=NOT_FOUND)
async def list_policies(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    await existing_group(db, group_id)
    return await crud.get_scaling_rules_by_autoscaling_group(db, group_id)


@v2.post("/groups/{group_id}/policies", response_model=Policy, status_code=status.HTTP_201_CREATED,
         tags=["policies"], responses=NOT_FOUND)
async def create_policy(group_id: uuid.UUID, payload: PolicyCreate, db: AsyncSession = Depends(get_session)):
    await existing_group(db, group_id)
    check_policy_window(payload.metric_name, payload.evaluation_period)
    return await crud.create_scaling_rule(db, {**payload.model_dump(), "autoscaling_group_id": group_id})


@v2.get("/policies/{policy_id}", response_model=Policy, tags=["policies"], responses=NOT_FOUND)
async def get_policy(policy_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    policy = await crud.get_scaling_rule(db, policy_id)
    if not policy:
        raise not_found("Policy")
    return policy


@v2.patch("/policies/{policy_id}", response_model=Policy, tags=["policies"], responses=NOT_FOUND)
async def update_policy(policy_id: uuid.UUID, payload: PolicyUpdate, db: AsyncSession = Depends(get_session)):
    current = await crud.get_scaling_rule(db, policy_id)
    if not current:
        raise not_found("Policy")
    check_policy_window(payload.metric_name or current.metric_name,
                        payload.evaluation_period or current.evaluation_period)
    return await crud.update_scaling_rule(db, policy_id, payload.model_dump(exclude_none=True))


@v2.delete("/policies/{policy_id}", status_code=status.HTTP_204_NO_CONTENT, tags=["policies"], responses=NOT_FOUND)
async def delete_policy(policy_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    if not await crud.delete_scaling_rule(db, policy_id):
        raise not_found("Policy")


# ---- Cluster profiles ----

@v2.get("/cluster-profiles", response_model=list[ClusterProfile], tags=["cluster profiles"])
async def list_cluster_profiles(db: AsyncSession = Depends(get_session)):
    rows = await db.execute(select(ClusterConfigurationProfile).order_by(ClusterConfigurationProfile.created_at))
    return rows.scalars().all()


@v2.post("/cluster-profiles", response_model=ClusterProfile, status_code=status.HTTP_201_CREATED,
         tags=["cluster profiles"])
async def create_cluster_profile(payload: ClusterProfileCreate, db: AsyncSession = Depends(get_session)):
    return await crud.create_cluster_configuration_profile(db, payload.model_dump())


@v2.get("/cluster-profiles/{profile_id}", response_model=ClusterProfile, tags=["cluster profiles"],
        responses=NOT_FOUND)
async def get_cluster_profile(profile_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    profile = await crud.get_cluster_configuration_profile(db, profile_id)
    if not profile:
        raise not_found("Cluster profile")
    return profile


@v2.patch("/cluster-profiles/{profile_id}", response_model=ClusterProfile, tags=["cluster profiles"],
          responses=NOT_FOUND)
async def update_cluster_profile(profile_id: uuid.UUID, payload: ClusterProfileUpdate,
                                 db: AsyncSession = Depends(get_session)):
    profile = await crud.update_cluster_configuration_profile(db, profile_id, payload.model_dump(exclude_none=True))
    if not profile:
        raise not_found("Cluster profile")
    return profile


@v2.delete("/cluster-profiles/{profile_id}", status_code=status.HTTP_204_NO_CONTENT, tags=["cluster profiles"],
           responses={**NOT_FOUND, 409: error("A group uses the profile")})
async def delete_cluster_profile(profile_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    try:
        profile = await crud.delete_cluster_configuration_profile(db, profile_id)
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if not profile:
        raise not_found("Cluster profile")


# ---- Launch templates ----

async def engine_check(coro):
    """A check against the engine: 422 when it fails, 502 / 504 when the engine is not reachable"""
    try:
        return await coro
    except InvalidVersion as e:
        raise unprocessable(str(e))
    except sdk.Error as e:
        if "timed out" in str(e).lower() or "timeout" in str(e).lower():
            raise HTTPException(status_code=status.HTTP_504_GATEWAY_TIMEOUT, detail=f"The engine did not answer: {e}")
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=f"The engine could not be asked: {e}")


async def existing_launch_template(db: AsyncSession, template_id: uuid.UUID):
    template = await crud.get_launch_template(db, template_id)
    if template is None:
        raise not_found("Launch template")
    return template


async def check_group_names(db: AsyncSession, template_id: uuid.UUID, init_kind: str | None, refs: set[str]) -> None:
    """The groups that launch a sysprep version from now on ('$Latest' / '$Default') can name its VMs"""
    for group in await crud.groups_using_launch_template(db, template_id):
        if group.launch_template_version in refs:
            try:
                check_naming_template(init_kind, group.naming_template)
            except InvalidVersion as e:
                raise unprocessable(f"Group {group.name}: {e}")


VERSION_PATH = Path(pattern=r"^(\$Default|\$Latest|[1-9][0-9]{0,8})$",
                    description="A version number, '$Default' or '$Latest'")


@v2.get("/launch-templates", response_model=list[LaunchTemplate], tags=["launch templates"])
async def list_launch_templates(db: AsyncSession = Depends(get_session)):
    return await crud.list_launch_templates(db)


@v2.post("/launch-templates", response_model=LaunchTemplate, status_code=status.HTTP_201_CREATED,
         tags=["launch templates"], responses={409: error("The name is taken")})
async def create_launch_template(payload: LaunchTemplateCreate, db: AsyncSession = Depends(get_session)):
    """A launch template with its version 1, which is the default and the latest one"""
    init_kind, _ = await engine_check(check_version(controller.ovirt, payload.version))
    try:
        return await crud.create_launch_template(db, payload.name, payload.description, payload.version.model_dump(),
                                                 init_kind)
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))


@v2.get("/launch-templates/{launch_template_id}", response_model=LaunchTemplate, tags=["launch templates"],
        responses=NOT_FOUND)
async def get_launch_template(launch_template_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    return await existing_launch_template(db, launch_template_id)


@v2.patch("/launch-templates/{launch_template_id}", response_model=LaunchTemplate, tags=["launch templates"],
          responses={**NOT_FOUND, 409: error("The name is taken")})
async def update_launch_template(launch_template_id: uuid.UUID, payload: LaunchTemplateUpdate,
                                 db: AsyncSession = Depends(get_session)):
    """default_version: groups with '$Default' launch that version from now on"""
    await existing_launch_template(db, launch_template_id)
    changes = payload.model_dump(exclude_unset=True)
    if changes.get("default_version") is not None:
        version = await crud.get_launch_template_version(db, launch_template_id, changes["default_version"])
        if version is None:
            raise unprocessable(f"Version {changes['default_version']} does not exist")
        await check_group_names(db, launch_template_id, version.init_kind, {DEFAULT_VERSION})
    try:
        template = await crud.update_launch_template(db, launch_template_id, changes)
    except ValueError as e:
        raise unprocessable(str(e))
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if template is None:
        raise not_found("Launch template")
    return template


@v2.delete("/launch-templates/{launch_template_id}", status_code=status.HTTP_204_NO_CONTENT,
           tags=["launch templates"], responses={**NOT_FOUND, 409: error("A group uses the launch template")})
async def delete_launch_template(launch_template_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    try:
        template = await crud.delete_launch_template(db, launch_template_id)
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if template is None:
        raise not_found("Launch template")


@v2.get("/launch-templates/{launch_template_id}/versions", response_model=list[LaunchTemplateVersion],
        tags=["launch templates"], responses=NOT_FOUND)
async def list_launch_template_versions(launch_template_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """The newest first"""
    await existing_launch_template(db, launch_template_id)
    return await crud.list_launch_template_versions(db, launch_template_id)


@v2.post("/launch-templates/{launch_template_id}/versions", response_model=LaunchTemplateVersion,
         status_code=status.HTTP_201_CREATED, tags=["launch templates"], responses=NOT_FOUND)
async def create_launch_template_version(launch_template_id: uuid.UUID, payload: LaunchTemplateVersionCreate,
                                         db: AsyncSession = Depends(get_session)):
    """
    Versions are never changed: a change is a new version. It becomes the latest one, so groups
    with '$Latest' launch it from now on; the default version stays.

    The engine objects it names must exist; custom_script must be what the OS of the template
    reads (cloud-config YAML, ignition JSON without /etc/hostname, sysprep XML). warnings tells
    what is accepted but may not work as expected (a static IP address for more than one VM).
    """
    await existing_launch_template(db, launch_template_id)
    given = payload.model_dump(exclude_unset=True)
    source = given.pop("source_version", None)
    if source is not None:
        base = await crud.get_launch_template_version(db, launch_template_id, source)
        if base is None:
            raise unprocessable(f"Version {source} does not exist")
        given = {**crud.version_data(base), **given}
    try:
        data = LaunchTemplateData(**given)
    except ValidationError as e:
        raise RequestValidationError([{**err, "loc": ("body", *err["loc"])} for err in e.errors(include_url=False)])

    init_kind, warnings = await engine_check(check_version(controller.ovirt, data))
    await check_group_names(db, launch_template_id, init_kind, {LATEST_VERSION})
    version = await crud.create_launch_template_version(db, launch_template_id, data.model_dump(), init_kind)
    if version is None:
        raise not_found("Launch template")
    return LaunchTemplateVersion.model_validate(version).model_copy(update={"warnings": warnings})


@v2.get("/launch-templates/{launch_template_id}/versions/{version}", response_model=LaunchTemplateVersion,
        tags=["launch templates"], responses=NOT_FOUND)
async def get_launch_template_version(launch_template_id: uuid.UUID, version: str = VERSION_PATH,
                                      db: AsyncSession = Depends(get_session)):
    found = await crud.resolve_launch_template_version(db, launch_template_id, version)
    if found is None:
        raise not_found("Launch template version")
    return found


@v2.delete("/launch-templates/{launch_template_id}/versions/{version}", status_code=status.HTTP_204_NO_CONTENT,
           tags=["launch templates"],
           responses={**NOT_FOUND, 409: error("The default or latest version, or one groups or instances use")})
async def delete_launch_template_version(launch_template_id: uuid.UUID, version: int = Path(gt=0),
                                         db: AsyncSession = Depends(get_session)):
    try:
        deleted = await crud.delete_launch_template_version(db, launch_template_id, version)
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if deleted is None:
        raise not_found("Launch template version")


# ---- Instances ----
# {vm_id} is the oVirt VM id

@v2.get("/instances", response_model=list[Instance], tags=["instances"])
async def list_instances(autoscaling_group_id: Optional[uuid.UUID] = None, db: AsyncSession = Depends(get_session)):
    query = select(InstanceRow).order_by(InstanceRow.created_at, InstanceRow.id)
    if autoscaling_group_id is not None:
        query = query.where(InstanceRow.autoscaling_group_id == autoscaling_group_id)
    return (await db.execute(query)).scalars().all()


@v2.get("/instances/{vm_id}", response_model=Instance, tags=["instances"], responses=NOT_FOUND)
async def get_instance(vm_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    instance = await crud.get_instance(db, vm_id)
    if not instance:
        raise not_found("Instance")
    return instance


@v2.delete("/instances/{vm_id}", response_model=Instance, status_code=status.HTTP_202_ACCEPTED, tags=["instances"],
           responses={**NOT_FOUND, 409: error("decrement_desired_capacity at min_size, or a graceful removal "
                                              "outside a group")})
async def delete_instance(
    vm_id: uuid.UUID,
    force: bool = False,
    decrement_desired_capacity: bool = False,
    db: AsyncSession = Depends(get_session)
):
    """
    Remove this instance instead of one the controller would choose (like AWS
    TerminateInstanceInAutoScalingGroup). With decrement_desired_capacity=true the group is
    scaled down by exactly this VM.

    - gracefully (force=false): an instance in service gets the termination notice of its group,
      then its load balancer members drain, the terminating lifecycle hooks run and the VM is deleted
    - force=true: the VM is deleted right away, without notice, drain and hooks; like every
      removal, it ends with autoscaling:EC2_INSTANCE_TERMINATE to the targets of the group
    - decrement_desired_capacity=true: desired_capacity is lowered by one (409 at min_size);
      otherwise the group launches a replacement

    The request is stored with the instance (termination_requested: 'drain' or 'immediate') and
    carried out by the active controller. It is never cancelled, also not when the group needs
    capacity again. Scale-in protection does not apply.
    """
    try:
        instance = await crud.request_instance_termination(
            db, vm_id, IMMEDIATE if force else DRAIN, decrement_desired_capacity, now=controller.clock()
        )
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if not instance:
        raise not_found("Instance")

    group = await crud.get_autoscaling_group(db, instance.autoscaling_group_id) if instance.autoscaling_group_id else None
    await db.commit()  # do not hold the connection while the termination starts
    await controller.on_termination_requested(instance, group)
    return instance


@v2.post("/instances/{vm_id}/set-protection", response_model=Instance, tags=["instances"], responses=NOT_FOUND)
async def set_instance_protection(vm_id: uuid.UUID, payload: InstanceProtection,
                                  db: AsyncSession = Depends(get_session)):
    """Like AWS SetInstanceProtection: a protected instance is not chosen for scale in"""
    instance = await lc.set_protection(db, vm_id, payload.protected_from_scale_in)
    if not instance:
        raise not_found("Instance")
    return instance


@v2.post("/instances/{vm_id}/detach", response_model=Instance, tags=["instances"],
         responses={**NOT_FOUND, 409: error("Not in service, or decrement_desired_capacity at min_size")})
async def detach_instance(vm_id: uuid.UUID, payload: DetachInstance, db: AsyncSession = Depends(get_session)):
    """
    Like AWS DetachInstances: the VM keeps running in oVirt but leaves the group (no
    lifecycle hooks run). Only an instance in service.
    Answers the instance as it was; an instance in load balancer pools is Detaching until its
    members have drained for the deregistration delay and are deleted.
    """
    instance = await crud.get_instance(db, vm_id)
    if not instance:
        raise not_found("Instance")
    group = await crud.get_autoscaling_group(db, instance.autoscaling_group_id) if instance.autoscaling_group_id else None
    name = await controller._vm_name(instance, group.naming_template) if group else str(vm_id)
    try:
        detached = await lc.detach_instance(db, vm_id, payload.decrement_desired_capacity, controller.clock(),
                                            f"Detaching VM: {name}")
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if not detached:
        raise not_found("Instance")
    logger.info(f"[{group.name if group else 'unassigned'}:{name}] Detached via the API")
    return detached


async def named_instance(db: AsyncSession, vm_id: uuid.UUID):
    """The instance, its group and its VM name; 404 when it does not exist"""
    instance = await crud.get_instance(db, vm_id)
    if not instance:
        raise not_found("Instance")
    group = await crud.get_autoscaling_group(db, instance.autoscaling_group_id) if instance.autoscaling_group_id else None
    name = await controller._vm_name(instance, group.naming_template) if group else str(vm_id)
    return instance, group, name


@v2.post("/instances/{vm_id}/set-health", response_model=Instance, tags=["instances"],
         responses={**NOT_FOUND, 409: error("Not in service, in the grace period, or the replacement has started")})
async def set_instance_health(vm_id: uuid.UUID, payload: InstanceHealth, db: AsyncSession = Depends(get_session)):
    """
    Like AWS SetInstanceHealth. Unhealthy: the instance in service is replaced like one that
    failed its health check, by the instance maintenance policy of its group (a replacement
    first, or the instance terminated first). Scale-in protection does not prevent it.
    Healthy takes it back until the replacement has started.
    """
    before, group, name = await named_instance(db, vm_id)
    health_before = before.health_status
    try:
        instance = await lb_crud.set_health(db, vm_id, payload.health_status, payload.should_respect_grace_period,
                                            controller.clock())
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if not instance:
        raise not_found("Instance")
    logger.info(f"[{group.name if group else 'unassigned'}:{name}] Set {payload.health_status} via the API")
    if group and instance.health_status != health_before:
        # a failed health check has its event from the controller
        if instance.health_status == lifecycle.UNHEALTHY:
            event = unhealthy_event(group, name, instance.health_status_reason)
            controller.notifier.send_warning(f"[{group.name}] {event}", vm_id=str(vm_id))
        else:
            controller.notifier.send_info(f"[{group.name}] Instance {name} was set healthy via the API, "
                                          f"it is not replaced", vm_id=str(vm_id))
    return instance


@v2.post("/instances/{vm_id}/enter-standby", response_model=Instance, tags=["instances"],
         responses={**NOT_FOUND, 409: error("Not in service, or decrement_desired_capacity at min_size")})
async def enter_standby(vm_id: uuid.UUID, payload: EnterStandby, db: AsyncSession = Depends(get_session)):
    """
    Like AWS EnterStandby: the VM keeps running in the group but serves no more and does not
    count. An instance in load balancer pools is EnteringStandby until its members have drained
    for the deregistration delay and are deleted, then Standby.
    """
    _, group, name = await named_instance(db, vm_id)
    try:
        instance = await lb_crud.enter_standby(db, vm_id, payload.decrement_desired_capacity, controller.clock(),
                                               f"Moving VM to standby: {name}")
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if not instance:
        raise not_found("Instance")
    logger.info(f"[{group.name if group else 'unassigned'}:{name}] Moved to standby via the API")
    return instance


@v2.post("/instances/{vm_id}/exit-standby", response_model=Instance, tags=["instances"],
         responses={**NOT_FOUND, 409: error("Not in standby, or the group is at max_size")})
async def exit_standby(vm_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """
    Like AWS ExitStandby: desired_capacity goes up by one; the instance is Pending until it
    is registered in the load balancer pools of its group again, then InService
    """
    _, group, name = await named_instance(db, vm_id)
    try:
        instance = await lb_crud.exit_standby(db, vm_id, controller.clock(), f"Moving VM out of standby: {name}")
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if not instance:
        raise not_found("Instance")
    logger.info(f"[{group.name}:{name}] Moved out of standby via the API")
    if controller.is_leader:
        controller._spawn_enter_service(group, str(vm_id), name)
    return instance


# ---- Instance refresh ----

def refresh_preferences(group, preferences: RefreshPreferences) -> dict:
    """The preferences with the defaults of the group resolved: 422 when the percentages do not go together"""
    policy = group.instance_maintenance_policy or {}
    values = preferences.model_dump()
    for key, default in (("min_healthy_percentage", lifecycle.DEFAULT_MIN_HEALTHY),
                         ("max_healthy_percentage", lifecycle.DEFAULT_MAX_HEALTHY)):
        if values[key] is None:
            values[key] = policy.get(key, default)
    try:
        InstanceMaintenancePolicy(min_healthy_percentage=values["min_healthy_percentage"],
                                  max_healthy_percentage=values["max_healthy_percentage"])
    except ValidationError as e:
        raise unprocessable("; ".join(err["msg"] for err in e.errors()))
    if values["instance_warmup"] is None:
        values["instance_warmup"] = group.health_check_grace_period
    return values


async def existing_refresh(db: AsyncSession, refresh_id: uuid.UUID):
    row = await refresh_crud.get_refresh(db, refresh_id)
    if row is None:
        raise not_found("Instance refresh")
    return row


@v2.post("/groups/{group_id}/instance-refreshes", response_model=InstanceRefresh,
         status_code=status.HTTP_201_CREATED, tags=["instance refresh"],
         responses={**NOT_FOUND, 409: error("The group is being deleted or has an instance refresh that has not ended")})
async def start_instance_refresh(group_id: uuid.UUID, payload: InstanceRefreshCreate,
                                 db: AsyncSession = Depends(get_session)):
    """
    Like AWS StartInstanceRefresh: the instances of the group are replaced in batches, bounded
    by the minimum and maximum healthy percentage, by instances of the launch template version
    the group launches. The desired configuration, when given, is set on the group right away
    (scale out launches it too); a rollback restores the previous one.

    The minimum and maximum healthy percentage default to the instance maintenance policy of
    the group (90 / 100 without one), the warmup to its health check grace period. 422: the
    desired launch template version does not exist or cannot name the VMs of the group.
    """
    group = await existing_group(db, group_id)
    desired = payload.desired_configuration
    if desired is not None:
        await check_launch(db, desired.launch_template_id, desired.launch_template_version, group.naming_template)
    preferences = refresh_preferences(group, payload.preferences)
    try:
        row = await refresh_crud.start_refresh(db, group_id, desired.model_dump() if desired else None, preferences)
    except LookupError:
        raise not_found("Group")
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    logger.info(f"[{group.name}] Instance refresh {row.id} started via the API")
    return row


@v2.get("/groups/{group_id}/instance-refreshes", response_model=list[InstanceRefresh], tags=["instance refresh"],
        responses=NOT_FOUND)
async def list_instance_refreshes(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """Like AWS DescribeInstanceRefreshes: the refreshes of the group, the newest first (at most 50)"""
    await existing_group(db, group_id)
    return await refresh_crud.list_refreshes(db, group_id)


@v2.get("/instance-refreshes/{refresh_id}", response_model=InstanceRefresh, tags=["instance refresh"],
        responses=NOT_FOUND)
async def get_instance_refresh(refresh_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    return await existing_refresh(db, refresh_id)


@v2.post("/instance-refreshes/{refresh_id}/cancel", response_model=InstanceRefresh, tags=["instance refresh"],
         responses={**NOT_FOUND, 409: error("The refresh is not Pending or InProgress")})
async def cancel_instance_refresh(refresh_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """
    Like AWS CancelInstanceRefresh: no more instances are replaced; the replacements already
    started finish (Cancelling, then Cancelled). The configuration of the group stays as it is.
    """
    try:
        row = await refresh_crud.cancel_refresh(db, refresh_id, controller.clock())
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if row is None:
        raise not_found("Instance refresh")
    logger.info(f"[api] Instance refresh {refresh_id} cancelled")
    return row


@v2.post("/instance-refreshes/{refresh_id}/rollback", response_model=InstanceRefresh, tags=["instance refresh"],
         responses={**NOT_FOUND, 409: error("The refresh is not Pending or InProgress, or has no desired configuration")})
async def rollback_instance_refresh(refresh_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """
    Like AWS RollbackInstanceRefresh: the configuration of the group before the refresh is
    restored, and the instances the refresh replaced are replaced back (RollbackInProgress).
    """
    try:
        row = await refresh_crud.rollback_refresh(db, refresh_id)
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if row is None:
        raise not_found("Instance refresh")
    logger.info(f"[api] Instance refresh {refresh_id} rolled back")
    return row


# ---- Load balancers (ovirt-provider-ovn) ----

async def provider(coro, what: str | None = None):
    """A request to ovirt-provider-ovn: 422 when `what` does not exist, 502 when it cannot be asked"""
    try:
        return await coro
    except ProviderError as e:
        if e.not_found and what:
            raise unprocessable(f"{what} does not exist at ovirt-provider-ovn")
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY,
                            detail=f"ovirt-provider-ovn could not be asked: {e}")


async def attachments_out(db: AsyncSession, rows) -> list[LoadBalancerAttachment]:
    counts = await lb_crud.member_counts(db, [row.id for row in rows])
    return [LoadBalancerAttachment.model_validate(row).model_copy(update={"members": counts.get(str(row.id), {})})
            for row in rows]


async def existing_attachment(db: AsyncSession, attachment_id: uuid.UUID):
    row = await lb_crud.get_attachment(db, attachment_id)
    if row is None:
        raise not_found("Load balancer attachment")
    return row


async def nic_warnings(db: AsyncSession, group, network: dict) -> list[str]:
    """The VMs of the group need a NIC on the network of the subnet: only a warning, the engine does not tell"""
    version = await crud.resolve_launch_template_version(db, group.launch_template_id, group.launch_template_version)
    await db.commit()
    if version is None:
        return []
    launch = LaunchSpec.of(version)
    try:
        names = await controller.ovirt.nic_networks(launch.template_id, list(launch.vnic_profiles))
    except Exception as e:
        return [f"The NICs of the launch template could not be checked: {e}"]
    if network.get("name") not in names:
        return [f"The VMs of launch template version {launch.version_number} have no NIC on network "
                f"{network.get('name')} (NICs on: {', '.join(names) or 'none'}): they cannot be registered in "
                f"the pool unless they get one"]
    return []


@v2.get("/groups/{group_id}/load-balancers", response_model=list[LoadBalancerAttachment],
        tags=["load balancers"], responses=NOT_FOUND)
async def list_load_balancers(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    await existing_group(db, group_id)
    return await attachments_out(db, await lb_crud.list_attachments(db, group_id))


@v2.post("/groups/{group_id}/load-balancers", response_model=LoadBalancerAttachment,
         status_code=status.HTTP_201_CREATED, tags=["load balancers"],
         responses={**NOT_FOUND, 409: error("The group uses this port of the pool already, or is being deleted"),
                    502: error("ovirt-provider-ovn is not configured or could not be asked")})
async def attach_load_balancer(group_id: uuid.UUID, payload: LoadBalancerAttachmentCreate,
                               db: AsyncSession = Depends(get_session)):
    """
    Like AWS AttachLoadBalancerTargetGroups: every instance in service of the group becomes a
    member of the pool (ovirt-provider-ovn, Octavia API), new instances before they are in
    service. 422 when the pool or subnet does not exist.
    """
    group = await existing_group(db, group_id)
    if group.marked_for_deletion:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="The group is being deleted")
    await db.commit()  # do not hold the connection during the provider calls
    client = controller.lb.client
    if not client.configured:
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY,
                            detail="The load balancers are not configured: see [LOAD_BALANCING]")
    pool = await provider(client.get_pool(payload.pool_id), f"Pool {payload.pool_id}")
    loadbalancer_id = next((lb.get("id") for lb in pool.get("loadbalancers") or [] if lb.get("id")), None)
    subnet_id = payload.subnet_id
    if subnet_id is None and loadbalancer_id:
        balancer = await provider(client.get_loadbalancer(loadbalancer_id), f"Load balancer {loadbalancer_id}")
        subnet_id = balancer.get("vip_subnet_id")
    warnings = []
    if subnet_id:
        subnet = await provider(client.get_subnet(subnet_id), f"Subnet {subnet_id}")
        network = await provider(client.get_network(subnet["network_id"]), f"Network {subnet['network_id']}")
        warnings += await nic_warnings(db, group, network)
    else:
        warnings.append("Neither the request nor the load balancer names a subnet: members get the first address "
                        "of the VM")
    if group.health_check_type == "lb" and not pool.get("healthmonitor_id"):
        warnings.append("The pool has no health monitor: the lb health check of the group only sees the VMs")
    try:
        row = await lb_crud.create_attachment(db, group_id, {
            "pool_id": payload.pool_id, "loadbalancer_id": loadbalancer_id, "protocol_port": payload.protocol_port,
            "subnet_id": subnet_id, "deregistration_delay": payload.deregistration_delay,
        })
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    logger.info(f"[{group.name}] Pool {payload.pool_id} (port {payload.protocol_port}) attached")
    out = (await attachments_out(db, [row]))[0]
    return out.model_copy(update={"warnings": warnings})


@v2.patch("/load-balancer-attachments/{attachment_id}", response_model=LoadBalancerAttachment,
          tags=["load balancers"], responses={**NOT_FOUND, 409: error("The pool is being removed")})
async def update_load_balancer_attachment(attachment_id: uuid.UUID, payload: LoadBalancerAttachmentUpdate,
                                          db: AsyncSession = Depends(get_session)):
    """The deregistration delay applies to members that start draining from now on"""
    try:
        row = await lb_crud.update_attachment(db, attachment_id, payload.model_dump(exclude_unset=True))
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if row is None:
        raise not_found("Load balancer attachment")
    return (await attachments_out(db, [row]))[0]


@v2.delete("/load-balancer-attachments/{attachment_id}", response_model=LoadBalancerAttachment,
           status_code=status.HTTP_202_ACCEPTED, tags=["load balancers"], responses=NOT_FOUND)
async def detach_load_balancer(attachment_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """
    Like AWS DetachLoadBalancerTargetGroups: the attachment is Removing; the controller drains
    its members for the deregistration delay, deletes them, then the attachment
    """
    row = await lb_crud.remove_attachment(db, attachment_id)
    if row is None:
        raise not_found("Load balancer attachment")
    return (await attachments_out(db, [row]))[0]


@v2.get("/load-balancer-attachments/{attachment_id}/members", response_model=list[LoadBalancerMember],
        tags=["load balancers"], responses=NOT_FOUND)
async def list_load_balancer_members(attachment_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """The members of the instances in the pool, with the operating status of the last check"""
    await existing_attachment(db, attachment_id)
    return await lb_crud.members_of_attachment(db, attachment_id)


@v2.get("/instances/{vm_id}/lifecycle-actions", response_model=list[LifecycleAction], tags=["lifecycle"],
        responses=NOT_FOUND)
async def list_instance_lifecycle_actions(vm_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """The lifecycle actions of the instance, open and completed ones of its current transition"""
    if not await crud.get_instance(db, vm_id):
        raise not_found("Instance")
    return await lc.actions_of_instance(db, vm_id)


# ---- What the instance itself may do: an SSO token, or its instance token ----

instance_public = APIRouter(prefix="/v2/instances")
INSTANCE_ERRORS = {**ERRORS, 401: error("No token, or neither the engine nor the instance accepts it"),
                   403: error("The user may not do this, or the token is the one of another instance")}


def _api_ca_pem() -> str | None:
    """The CA the helper in the guest trusts for the API: the engine's ([OVIRT] ca-file)"""
    try:
        with open(config.OVIRT_CA_FILE or "", encoding="ascii") as f:
            pem = f.read()
    except (OSError, ValueError):
        return None
    return pem if "BEGIN CERTIFICATE" in pem else None


@instance_public.get("/{vm_id}/metadata", response_model=InstanceMetadata, response_model_exclude_none=True,
                     tags=["metadata"], responses={**INSTANCE_ERRORS, **NOT_FOUND},
                     dependencies=[Depends(instance_reader_or_user)])
async def get_instance_metadata(vm_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """
    The metadata of an instance of a group, in the paths of the AWS instance metadata (404: the
    VM is in no group). For ovirt-ovn-metadata-agent-autoscaling on the hypervisors (an SSO token
    with the role [AUTH] metadata-reader-role-id) and the instance itself (its instance token,
    {{ instance_token }}); users of the API may read it too. Built from the database only.
    """
    rows = await metadata_crud.metadata_rows(db, vm_id)
    if rows is None:
        raise not_found("Instance")
    inst, group, version, actions = rows
    ca_pem = _api_ca_pem() if metadata.helper_wanted(version) else None
    return metadata.build(inst, group, version, actions, config.public_api_url(), ca_pem)


@instance_public.post("/{vm_id}/complete-lifecycle-action", response_model=LifecycleAction, tags=["lifecycle"],
                      responses={**INSTANCE_ERRORS, **NOT_FOUND,
                                 409: error("Already completed, or several hooks wait: name one")},
                      dependencies=[Depends(instance_or_user)])
async def complete_instance_lifecycle_action(vm_id: uuid.UUID, payload: InstanceLifecycleActionResult,
                                             db: AsyncSession = Depends(get_session)):
    """
    Like AWS CompleteLifecycleAction with the instance id instead of the token: by a user of the
    API or by the instance itself (its instance token)
    """
    try:
        action = await lc.complete_instance_action(db, vm_id, payload.lifecycle_hook_name, payload.result,
                                                   controller.clock())
    except LookupError as e:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(e))
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    controller.on_lifecycle_action_completed()
    return action


@instance_public.post("/{vm_id}/record-lifecycle-action-heartbeat", response_model=LifecycleAction,
                      tags=["lifecycle"],
                      responses={**INSTANCE_ERRORS, **NOT_FOUND,
                                 409: error("Already completed, or several hooks wait: name one")},
                      dependencies=[Depends(instance_or_user)])
async def record_instance_lifecycle_action_heartbeat(vm_id: uuid.UUID, payload: InstanceLifecycleActionHeartbeat,
                                                     db: AsyncSession = Depends(get_session)):
    """
    Like AWS RecordLifecycleActionHeartbeat with the instance id instead of the token: the
    heartbeat timeout of the open action starts again (never past its global timeout). For a
    client that did not get the message of the hook, e.g. to extend a long drain
    """
    try:
        return await lc.heartbeat_instance_action(db, vm_id, payload.lifecycle_hook_name, controller.clock())
    except LookupError as e:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(e))
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))


# ---- Lifecycle actions by their token (no SSO token: the action token is the permission) ----

lifecycle_public = APIRouter(prefix="/v2/lifecycle-actions", tags=["lifecycle"])
ACTION_ERRORS = {404: error("No such lifecycle action"), 409: error("The action is completed"),
                 422: ERRORS[422]}


@lifecycle_public.post("/{token}/complete", response_model=LifecycleAction, responses=ACTION_ERRORS)
async def complete_lifecycle_action(token: str, payload: LifecycleActionResult,
                                    db: AsyncSession = Depends(get_session)):
    """
    Like AWS CompleteLifecycleAction: CONTINUE or ABANDON. The token comes in the message of
    the action (LifecycleActionToken, CompleteUrl); it permits nothing else.
    """
    try:
        action = await lc.complete_action(db, token, payload.result, controller.clock())
    except LookupError as e:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(e))
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    controller.on_lifecycle_action_completed()
    return action


@lifecycle_public.post("/{token}/heartbeat", response_model=LifecycleAction, responses=ACTION_ERRORS)
async def record_lifecycle_action_heartbeat(token: str, db: AsyncSession = Depends(get_session)):
    """Like AWS RecordLifecycleActionHeartbeat: the heartbeat timeout starts again"""
    try:
        return await lc.heartbeat(db, token, controller.clock())
    except LookupError as e:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(e))
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))


# ---- Lifecycle hooks ----

async def check_target_exists(db: AsyncSession, target_id: uuid.UUID | None) -> None:
    if target_id is not None and not await lc.get_target(db, target_id):
        raise unprocessable(f"Notification target {target_id} does not exist")


def send_hook_test(group, hook, target_row) -> None:
    """Like AWS: a new hook's target gets TEST_NOTIFICATION"""
    if target_row is None:
        return
    message = messages.test_notification(controller.clock(), group_name=group.name, group_id=group.id,
                                         hook_name=hook.name)
    controller.dispatcher.send(Target.of(target_row), message, group=group.name)


@v2.get("/groups/{group_id}/lifecycle-hooks", response_model=list[LifecycleHook], tags=["lifecycle"],
        responses=NOT_FOUND)
async def list_lifecycle_hooks(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    await existing_group(db, group_id)
    return await lc.list_hooks(db, group_id)


@v2.post("/groups/{group_id}/lifecycle-hooks", response_model=LifecycleHook, status_code=status.HTTP_201_CREATED,
         tags=["lifecycle"], responses={**NOT_FOUND, 409: error("The group has a hook of that name")})
async def create_lifecycle_hook(group_id: uuid.UUID, payload: LifecycleHookCreate,
                                db: AsyncSession = Depends(get_session)):
    """Applies to the transitions that start from now on; its target gets TEST_NOTIFICATION"""
    group = await existing_group(db, group_id)
    await check_target_exists(db, payload.notification_target_id)
    try:
        hook = await lc.create_hook(db, group_id, payload.model_dump())
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    target = await lc.get_target(db, hook.notification_target_id) if hook.notification_target_id else None
    send_hook_test(group, hook, target)
    return hook


@v2.get("/lifecycle-hooks/{hook_id}", response_model=LifecycleHook, tags=["lifecycle"], responses=NOT_FOUND)
async def get_lifecycle_hook(hook_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    hook = await lc.get_hook(db, hook_id)
    if not hook:
        raise not_found("Lifecycle hook")
    return hook


@v2.patch("/lifecycle-hooks/{hook_id}", response_model=LifecycleHook, tags=["lifecycle"],
          responses={**NOT_FOUND, 409: error("The group has a hook of that name")})
async def update_lifecycle_hook(hook_id: uuid.UUID, payload: LifecycleHookUpdate,
                                db: AsyncSession = Depends(get_session)):
    """The fields given change (notification_target_id / notification_metadata: null removes them)"""
    changes = payload.model_dump(exclude_unset=True)
    for key in ("name", "default_result", "heartbeat_timeout"):
        if changes.get(key, "") is None:
            del changes[key]
    await check_target_exists(db, changes.get("notification_target_id"))
    try:
        hook = await lc.update_hook(db, hook_id, changes)
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if not hook:
        raise not_found("Lifecycle hook")
    return hook


@v2.delete("/lifecycle-hooks/{hook_id}", status_code=status.HTTP_204_NO_CONTENT, tags=["lifecycle"],
           responses=NOT_FOUND)
async def delete_lifecycle_hook(hook_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """Its open actions are completed first: launching ones with ABANDON, terminating ones with CONTINUE"""
    if not await lc.delete_hook(db, hook_id, controller.clock()):
        raise not_found("Lifecycle hook")
    controller.on_lifecycle_action_completed()


# ---- Notification targets ----

def check_target(values: dict) -> None:
    """The fields a target of its type needs; 422 otherwise"""
    kind, url = values["type"], values.get("url") or ""
    scheme = urlsplit(url).scheme
    if kind in ("webhook", "sqs") and scheme not in ("http", "https"):
        raise unprocessable(f"A {kind} target needs an http(s) url")
    if kind in ("sns", "sqs") and not values.get("region"):
        raise unprocessable(f"A {kind} target needs a region")
    if kind == "sns" and not values.get("topic_arn"):
        raise unprocessable("An sns target needs topic_arn")
    if kind == "amqp":
        if scheme not in ("amqp", "amqps"):
            raise unprocessable("An amqp target needs an amqp:// or amqps:// url")
        if urlsplit(url).password:
            raise unprocessable("Give the AMQP password as secret, not in the url")


async def target_out(db: AsyncSession, row) -> NotificationTarget:
    fields = {name: getattr(row, name) for name in NotificationTarget.model_fields if hasattr(row, name)}
    return NotificationTarget(**fields, secret_set=bool(row.secret), used_by=await lc.target_users(db, row.id))


async def existing_target(db: AsyncSession, target_id: uuid.UUID):
    target = await lc.get_target(db, target_id)
    if target is None:
        raise not_found("Notification target")
    return target


@v2.get("/notification-targets", response_model=list[NotificationTarget], tags=["notifications"])
async def list_notification_targets(db: AsyncSession = Depends(get_session)):
    return [await target_out(db, row) for row in await lc.list_targets(db)]


NO_SECRET_KEY = {503: error("A secret is given, but the service has no key to encrypt it with "
                            "([DATABASE] secret-key-file)")}


def no_secret_key(e: SecretKeyError) -> HTTPException:
    return HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(e))


@v2.post("/notification-targets", response_model=NotificationTarget, status_code=status.HTTP_201_CREATED,
         tags=["notifications"], responses={409: error("The name is taken"), **NO_SECRET_KEY})
async def create_notification_target(payload: NotificationTargetCreate, db: AsyncSession = Depends(get_session)):
    values = payload.model_dump()
    check_target(values)
    try:
        return await target_out(db, await lc.create_target(db, values))
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    except SecretKeyError as e:
        raise no_secret_key(e)


@v2.get("/notification-targets/{target_id}", response_model=NotificationTarget, tags=["notifications"],
        responses=NOT_FOUND)
async def get_notification_target(target_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    return await target_out(db, await existing_target(db, target_id))


@v2.patch("/notification-targets/{target_id}", response_model=NotificationTarget, tags=["notifications"],
          responses={**NOT_FOUND, 409: error("The name is taken"), **NO_SECRET_KEY})
async def update_notification_target(target_id: uuid.UUID, payload: NotificationTargetUpdate,
                                     db: AsyncSession = Depends(get_session)):
    current = await existing_target(db, target_id)
    changes = payload.model_dump(exclude_unset=True)
    values = {key: getattr(current, key) for key in NotificationTargetBase.model_fields}
    values.update({key: value for key, value in changes.items() if key != "secret"
                   and (value is not None or key not in ("name", "verify_tls"))})
    values["secret"] = changes.get("secret")
    check_target(values)
    try:
        target = await lc.update_target(db, target_id, values)
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    except SecretKeyError as e:
        raise no_secret_key(e)
    if not target:
        raise not_found("Notification target")
    return await target_out(db, target)


@v2.delete("/notification-targets/{target_id}", status_code=status.HTTP_204_NO_CONTENT, tags=["notifications"],
           responses={**NOT_FOUND, 409: error("A lifecycle hook or a group sends to it")})
async def delete_notification_target(target_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    try:
        target = await lc.delete_target(db, target_id)
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if not target:
        raise not_found("Notification target")


@v2.post("/notification-targets/{target_id}/test", response_model=NotificationTestResult, tags=["notifications"],
         responses=NOT_FOUND)
async def test_notification_target(target_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """Deliver TEST_NOTIFICATION now, once, and tell whether the target accepted it"""
    target = Target.of(await existing_target(db, target_id))
    await db.commit()
    try:
        await controller.dispatcher.deliver(target, messages.test_notification(controller.clock(),
                                                                               target_name=target.name))
    except DeliveryError as e:
        return NotificationTestResult(delivered=False, error=str(e))
    return NotificationTestResult(delivered=True)


# ---- Notifications of groups ----

@v2.get("/groups/{group_id}/notifications", response_model=list[GroupNotification], tags=["notifications"],
        responses=NOT_FOUND)
async def list_group_notifications(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    await existing_group(db, group_id)
    return await lc.list_group_notifications(db, group_id)


@v2.put("/groups/{group_id}/notifications/{target_id}", response_model=GroupNotification, tags=["notifications"],
        responses=NOT_FOUND)
async def put_group_notification(group_id: uuid.UUID, target_id: uuid.UUID, payload: GroupNotificationPut,
                                 db: AsyncSession = Depends(get_session)):
    """Like AWS PutNotificationConfiguration: the events go to the target, which gets TEST_NOTIFICATION"""
    group = await existing_group(db, group_id)
    target = await existing_target(db, target_id)
    try:
        row = await lc.put_group_notification(db, group_id, target_id, sorted(set(payload.events)))
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    controller.dispatcher.send(Target.of(target), messages.test_notification(
        controller.clock(), group_name=group.name, group_id=group.id), group=group.name)
    return row


@v2.delete("/groups/{group_id}/notifications/{target_id}", status_code=status.HTTP_204_NO_CONTENT,
           tags=["notifications"], responses=NOT_FOUND)
async def delete_group_notification(group_id: uuid.UUID, target_id: uuid.UUID,
                                    db: AsyncSession = Depends(get_session)):
    if not await lc.delete_group_notification(db, group_id, target_id):
        raise not_found("Notification")


# ---- Scaling activities ----

@v2.get("/groups/{group_id}/activities", response_model=list[Activity], tags=["groups"], responses=NOT_FOUND)
async def list_activities(group_id: uuid.UUID, limit: int = Query(default=100, ge=1, le=1000),
                          db: AsyncSession = Depends(get_session)):
    """The newest first; kept [CONTROLLER] activity-retention-days"""
    await existing_group(db, group_id)
    return await lc.list_activities(db, group_id, limit)


@v2.get("/activities", response_model=list[Activity], tags=["groups"])
async def list_all_activities(limit: int = Query(default=100, ge=1, le=1000), db: AsyncSession = Depends(get_session)):
    """Activities of all groups, the newest first; those of a deleted group are gone with it"""
    return await lc.list_activities(db, None, limit)


app.include_router(public)
app.include_router(lifecycle_public)
app.include_router(instance_public)
app.include_router(v2, responses=ERRORS)
