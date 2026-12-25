import logging
import uuid
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Response, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

import config
from db.crud import (
    Conflict,
    create_autoscaling_group,
    create_cluster_configuration_profile,
    create_instance,
    create_scaling_rule,
    delete_cluster_configuration_profile,
    delete_scaling_rule,
    get_autoscaling_group,
    get_cluster_configuration_profile,
    get_instance,
    get_scaling_rule,
    get_scaling_rules_by_autoscaling_group,
    list_autoscaling_groups,
    list_instances,
    mark_autoscaling_group_for_deletion,
    request_instance_termination,
    update_autoscaling_group,
    update_cluster_configuration_profile,
    update_instance,
    update_scaling_rule,
)
from db.database import get_session
from db.models import ClusterConfigurationProfile as ClusterConfigModel
from db.models import ScalingRule as ScalingRuleModel
from db.schemas import (
    AutoScalingGroupCreate,
    AutoScalingGroupResponse,
    AutoScalingGroupUpdate,
    ClusterConfigurationProfileCreate,
    ClusterConfigurationProfileResponse,
    ClusterConfigurationProfileUpdate,
    InstanceCreate,
    InstanceResponse,
    InstanceUpdate,
    ScalingRuleCreate,
    ScalingRuleResponse,
    ScalingRuleUpdate,
    NULLABLE_GROUP_FIELDS,
    check_min_max,
)
from scaling_controller import DRAIN, IMMEDIATE, ScalingController

logging.basicConfig(
    level=config.LOG_LEVEL,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)

controller = ScalingController()


@asynccontextmanager
async def lifespan(app: FastAPI):
    controller.start()
    logger.info("ScalingController background task started")
    try:
        yield
    finally:
        await controller.stop()

app = FastAPI(
    title="oVirt AutoScaling API + Controller",
    version="1.1.0",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["GET"],
    allow_headers=["*"],
)


# ---- Health ----

@app.get("/healthz")
async def api_healthz(response: Response):
    health = controller.health()
    if not health["healthy"]:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return health

@app.get("/metrics", response_class=PlainTextResponse)
async def api_metrics():
    return PlainTextResponse(controller.render_metrics(), media_type="text/plain; version=0.0.4")


# ---- AutoScalingGroup Endpoints ----

@app.post(
    "/autoscaling_groups",
    response_model=AutoScalingGroupResponse,
    status_code=status.HTTP_201_CREATED
)
async def api_create_autoscaling_group(payload: AutoScalingGroupCreate, db: AsyncSession = Depends(get_session)):
    return await create_autoscaling_group(db, payload.model_dump())

@app.get(
    "/autoscaling_groups",
    response_model=list[AutoScalingGroupResponse]
)
async def api_list_autoscaling_groups(db: AsyncSession = Depends(get_session)):
    return await list_autoscaling_groups(db)

@app.get(
    "/autoscaling_groups/{group_id}",
    response_model=AutoScalingGroupResponse
)
async def api_get_autoscaling_group(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    sa = await get_autoscaling_group(db, group_id)
    if not sa:
        raise HTTPException(status_code=404, detail="AutoScalingGroup not found")
    return sa

@app.put(
    "/autoscaling_groups/{group_id}",
    response_model=AutoScalingGroupResponse
)
async def api_update_autoscaling_group(
    group_id: uuid.UUID,
    payload: AutoScalingGroupUpdate,
    db: AsyncSession = Depends(get_session)
):
    current = await get_autoscaling_group(db, group_id)
    if not current:
        raise HTTPException(status_code=404, detail="AutoScalingGroup not found")

    data = {
        key: value for key, value in payload.model_dump(exclude_unset=True).items()
        if value is not None or key in NULLABLE_GROUP_FIELDS
    }
    try:
        check_min_max(data.get("min_size", current.min_size), data.get("max_size", current.max_size))
    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(e))

    return await update_autoscaling_group(db, group_id, data)

@app.delete(
    "/autoscaling_groups/{group_id}",
    response_model=AutoScalingGroupResponse
)
async def api_delete_autoscaling_group(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    sa = await mark_autoscaling_group_for_deletion(db, group_id)
    if not sa:
        raise HTTPException(status_code=404, detail="AutoScalingGroup not found")
    return sa


# ---- ScalingRule Endpoints ----

@app.post(
    "/scaling_rules",
    response_model=ScalingRuleResponse,
    status_code=status.HTTP_201_CREATED
)
async def api_create_scaling_rule(payload: ScalingRuleCreate, db: AsyncSession = Depends(get_session)):
    if not await get_autoscaling_group(db, payload.autoscaling_group_id):
        raise HTTPException(status_code=404, detail="AutoScalingGroup not found")
    return await create_scaling_rule(db, payload.model_dump())

@app.get(
    "/scaling_rules",
    response_model=list[ScalingRuleResponse]
)
async def api_list_scaling_rules(db: AsyncSession = Depends(get_session)):
    rows = await db.execute(select(ScalingRuleModel))
    return rows.scalars().all()

@app.get(
    "/scaling_rules/{rule_id}",
    response_model=ScalingRuleResponse
)
async def api_get_scaling_rule(rule_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    sa = await get_scaling_rule(db, rule_id)
    if not sa:
        raise HTTPException(status_code=404, detail="ScalingRule not found")
    return sa

@app.get(
    "/autoscaling_groups/{group_id}/scaling_rules",
    response_model=list[ScalingRuleResponse]
)
async def api_get_group_rules(group_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    return await get_scaling_rules_by_autoscaling_group(db, group_id)

@app.put(
    "/scaling_rules/{rule_id}",
    response_model=ScalingRuleResponse
)
async def api_update_scaling_rule(
    rule_id: uuid.UUID,
    payload: ScalingRuleUpdate,
    db: AsyncSession = Depends(get_session)
):
    sa = await update_scaling_rule(db, rule_id, payload.model_dump(exclude_none=True))
    if not sa:
        raise HTTPException(status_code=404, detail="ScalingRule not found")
    return sa

@app.delete(
    "/scaling_rules/{rule_id}",
    response_model=ScalingRuleResponse
)
async def api_delete_scaling_rule(rule_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    sa = await delete_scaling_rule(db, rule_id)
    if not sa:
        raise HTTPException(status_code=404, detail="ScalingRule not found")
    return sa


# ---- ClusterConfigurationProfile Endpoints ----

@app.post(
    "/cluster_profiles",
    response_model=ClusterConfigurationProfileResponse,
    status_code=status.HTTP_201_CREATED
)
async def api_create_cluster_profile(
    payload: ClusterConfigurationProfileCreate,
    db: AsyncSession = Depends(get_session)
):
    return await create_cluster_configuration_profile(db, payload.model_dump())

@app.get(
    "/cluster_profiles",
    response_model=list[ClusterConfigurationProfileResponse]
)
async def api_list_cluster_profiles(db: AsyncSession = Depends(get_session)):
    rows = await db.execute(select(ClusterConfigModel))
    return rows.scalars().all()

@app.get(
    "/cluster_profiles/{profile_id}",
    response_model=ClusterConfigurationProfileResponse
)
async def api_get_cluster_profile(profile_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    sa = await get_cluster_configuration_profile(db, profile_id)
    if not sa:
        raise HTTPException(status_code=404, detail="ClusterConfigurationProfile not found")
    return sa

@app.put(
    "/cluster_profiles/{profile_id}",
    response_model=ClusterConfigurationProfileResponse
)
async def api_update_cluster_profile(
    profile_id: uuid.UUID,
    payload: ClusterConfigurationProfileUpdate,
    db: AsyncSession = Depends(get_session)
):
    sa = await update_cluster_configuration_profile(db, profile_id, payload.model_dump(exclude_none=True))
    if not sa:
        raise HTTPException(status_code=404, detail="ClusterConfigurationProfile not found")
    return sa

@app.delete(
    "/cluster_profiles/{profile_id}",
    response_model=ClusterConfigurationProfileResponse
)
async def api_delete_cluster_profile(profile_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    try:
        sa = await delete_cluster_configuration_profile(db, profile_id)
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if not sa:
        raise HTTPException(status_code=404, detail="ClusterConfigurationProfile not found")
    return sa


# ---- Instance Endpoints ----
# {instance_id} is the oVirt VM id

@app.post(
    "/instances",
    response_model=InstanceResponse,
    status_code=status.HTTP_201_CREATED
)
async def api_create_instance(payload: InstanceCreate, db: AsyncSession = Depends(get_session)):
    return await create_instance(db, payload.model_dump())

@app.get(
    "/instances",
    response_model=list[InstanceResponse]
)
async def api_list_instances(db: AsyncSession = Depends(get_session)):
    return await list_instances(db)

@app.get(
    "/instances/{instance_id}",
    response_model=InstanceResponse
)
async def api_get_instance(instance_id: uuid.UUID, db: AsyncSession = Depends(get_session)):
    sa = await get_instance(db, instance_id)
    if not sa:
        raise HTTPException(status_code=404, detail="Instance not found")
    return sa

@app.put(
    "/instances/{instance_id}",
    response_model=InstanceResponse
)
async def api_update_instance(
    instance_id: uuid.UUID,
    payload: InstanceUpdate,
    db: AsyncSession = Depends(get_session)
):
    sa = await update_instance(db, instance_id, payload.model_dump(exclude_none=True))
    if not sa:
        raise HTTPException(status_code=404, detail="Instance not found")
    return sa

@app.delete(
    "/instances/{instance_id}",
    response_model=InstanceResponse,
    status_code=status.HTTP_202_ACCEPTED
)
async def api_delete_instance(
    instance_id: uuid.UUID,
    drain: bool = False,
    decrement_desired_capacity: bool = False,
    db: AsyncSession = Depends(get_session)
):
    """
    Remove this instance instead of one the controller would choose. With
    drain=true&decrement_desired_capacity=true the group is scaled down by exactly this VM.

    - drain=true: its Jenkins agents are taken offline and the VM is deleted once it has no
      running jobs; drain=false: the VM is deleted right away, running jobs are interrupted
    - decrement_desired_capacity=true: desired_capacity is lowered by one (409 at min_size);
      otherwise the group creates a replacement

    The request is stored with the instance (termination_requested) and carried out by the
    active controller. It is never cancelled, also not when the group needs capacity again.
    """
    try:
        sa = await request_instance_termination(
            db, instance_id, DRAIN if drain else IMMEDIATE, decrement_desired_capacity
        )
    except Conflict as e:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(e))
    if not sa:
        raise HTTPException(status_code=404, detail="Instance not found")

    group = await get_autoscaling_group(db, sa.autoscaling_group_id) if sa.autoscaling_group_id else None
    await db.commit()  # do not hold the connection during the Jenkins calls
    await controller.on_termination_requested(sa, group)
    return sa


if __name__ == "__main__":
    import uvicorn
    # Passing the app object keeps a single module (and controller) instance; reload needs an import string
    uvicorn.run(
        "main:app" if config.API_RELOAD else app,
        host=config.API_HOST,
        port=config.API_PORT,
        reload=config.API_RELOAD
    )
