"""
The API v2 and the controller in one process.

Every /v2 path but POST /v2/tokens needs an SSO token of the engine, as
'Authorization: Bearer <token>' or 'X-Auth-Token: <token>', of a user the [AUTH] auth-plugin
allows. /healthz and /metrics are open (probes, Prometheus).
"""
import inspect
import logging
import uuid
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Response, Security, status
from fastapi.responses import PlainTextResponse
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ovirt_autoscaling import __version__, config
from ovirt_autoscaling.api.schemas import (
    ClusterProfile,
    ClusterProfileCreate,
    ClusterProfileUpdate,
    DesiredCapacity,
    Error,
    Group,
    GroupCreate,
    GroupUpdate,
    Info,
    Instance,
    Policy,
    PolicyCreate,
    PolicyUpdate,
    Token,
    TokenRequest,
)
from ovirt_autoscaling.auth import AuthError, Unauthorized
from ovirt_autoscaling.auth.authenticator import Authenticator
from ovirt_autoscaling.controller.policy import is_request_metric
from ovirt_autoscaling.controller.scaling import DRAIN, IMMEDIATE, ScalingController
from ovirt_autoscaling.db import crud
from ovirt_autoscaling.db.crud import Conflict
from ovirt_autoscaling.db.database import get_session
from ovirt_autoscaling.db.models import ClusterConfigurationProfile, Instance as InstanceRow
from ovirt_autoscaling.db.schemas import NULLABLE_GROUP_FIELDS, check_min_max

logging.basicConfig(
    level=config.LOG_LEVEL,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)

controller = ScalingController()
authenticator = Authenticator()


@asynccontextmanager
async def lifespan(app: FastAPI):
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
x_auth_token = APIKeyHeader(name="X-Auth-Token", auto_error=False, description="SSO token of the engine")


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


@app.get("/metrics", response_class=PlainTextResponse, tags=["service"])
async def metrics():
    return PlainTextResponse(controller.render_metrics(), media_type="text/plain; version=0.0.4")


@v2.get("/info", response_model=Info, tags=["service"])
async def get_info():
    health = controller.health()
    return Info(
        version=__version__,
        metrics_source=controller.metrics.source.name,
        min_evaluation_period=controller.metrics.source.min_evaluation_period,
        auth_plugin=config.AUTH_PLUGIN,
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


async def check_profile(db: AsyncSession, profile_id: uuid.UUID) -> None:
    if not await crud.get_cluster_configuration_profile(db, profile_id):
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                            detail=f"Cluster profile {profile_id} does not exist")


@v2.get("/groups", response_model=list[Group], tags=["groups"])
async def list_groups(db: AsyncSession = Depends(get_session)):
    return await crud.list_autoscaling_groups(db)


@v2.post("/groups", response_model=Group, status_code=status.HTTP_201_CREATED, tags=["groups"])
async def create_group(payload: GroupCreate, db: AsyncSession = Depends(get_session)):
    await check_profile(db, payload.cluster_configuration_profile_id)
    return await crud.create_autoscaling_group(db, payload.model_dump())


@v2.get("/groups/{group_id}", response_model=Group, tags=["groups"], responses=NOT_FOUND)
async def get_group(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    return await existing_group(db, group_id)


@v2.patch("/groups/{group_id}", response_model=Group, tags=["groups"], responses=NOT_FOUND)
async def update_group(group_id: uuid.UUID, payload: GroupUpdate, db: AsyncSession = Depends(get_session)):
    current = await existing_group(db, group_id)
    data = {
        key: value for key, value in payload.model_dump(exclude_unset=True).items()
        if value is not None or key in NULLABLE_GROUP_FIELDS
    }
    try:
        check_min_max(data.get("min_size", current.min_size), data.get("max_size", current.max_size))
    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(e))
    if "cluster_configuration_profile_id" in data:
        await check_profile(db, data["cluster_configuration_profile_id"])
    return await crud.update_autoscaling_group(db, group_id, data)


@v2.delete("/groups/{group_id}", response_model=Group, status_code=status.HTTP_202_ACCEPTED, tags=["groups"],
           responses=NOT_FOUND)
async def delete_group(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    """The group is marked for deletion; the controller deletes its VMs, then the group"""
    group = await crud.mark_autoscaling_group_for_deletion(db, group_id)
    if not group:
        raise not_found("Group")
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


@v2.get("/groups/{group_id}/instances", response_model=list[Instance], tags=["groups", "instances"],
        responses=NOT_FOUND)
async def list_group_instances(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    await existing_group(db, group_id)
    return await crud.get_instances_by_group(db, group_id)


# ---- Scaling policies ----

def check_policy_window(metric_name: str, evaluation_period: int) -> None:
    """The metrics source needs a window of a few samples (DWH samples about once a minute)"""
    minimum = controller.metrics.source.min_evaluation_period
    if not is_request_metric(metric_name) and evaluation_period < minimum:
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
           responses={**NOT_FOUND, 409: error("decrement_desired_capacity at min_size, or drain outside a group")})
async def delete_instance(
    vm_id: uuid.UUID,
    drain: bool = False,
    decrement_desired_capacity: bool = False,
    db: AsyncSession = Depends(get_session)
):
    """
    Remove this instance instead of one the controller would choose. With
    drain=true&decrement_desired_capacity=true the group is scaled down by exactly this VM.

    - drain=true: the instance is taken out of service (a Kubernetes node is cordoned and
      drained) and deleted once drained; drain=false: the VM is deleted right away
    - decrement_desired_capacity=true: desired_capacity is lowered by one (409 at min_size);
      otherwise the group creates a replacement

    The request is stored with the instance (termination_requested) and carried out by the
    active controller. It is never cancelled, also not when the group needs capacity again.
    """
    try:
        instance = await crud.request_instance_termination(
            db, vm_id, DRAIN if drain else IMMEDIATE, decrement_desired_capacity
        )
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if not instance:
        raise not_found("Instance")

    group = await crud.get_autoscaling_group(db, instance.autoscaling_group_id) if instance.autoscaling_group_id else None
    await db.commit()  # do not hold the connection during the Kubernetes calls
    await controller.on_termination_requested(instance, group)
    return instance


app.include_router(public)
app.include_router(v2, responses=ERRORS)
