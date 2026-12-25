import asyncio
import logging
import time
from datetime import datetime, timezone

import config
import jenkins_trigger
from db.crud import get_instance, update_instance
from db.database import get_db

logger = logging.getLogger(__name__)

QUEUE_POLL_INTERVAL = 5
BUILD_POLL_INTERVAL = 10
# find_build scans many builds, so it is not repeated on every queue poll
BUILD_LOOKUP_INTERVAL = 30


async def _wait_for_build_number(queue_number: int, vm_name: str, vm_ip: str) -> int | None:
    deadline = time.monotonic() + config.JENKINS_QUEUE_TIMEOUT
    next_lookup = 0.0
    while time.monotonic() < deadline:
        try:
            item = await asyncio.to_thread(jenkins_trigger.get_queue_item, queue_number)
            if item is None:
                # Queue items disappear a few minutes after the build starts: find the build
                # by its parameters (never "lastBuild" - it may belong to another VM)
                if time.monotonic() >= next_lookup:
                    logger.warning(f"[jenkins:{vm_name}] Queue item {queue_number} not found, looking up the build")
                    next_lookup = time.monotonic() + BUILD_LOOKUP_INTERVAL
                    build = await asyncio.to_thread(jenkins_trigger.find_build, vm_name, vm_ip)
                    if build:
                        return build['number']
            elif item.get('executable'):
                return item['executable']['number']
            elif item.get('cancelled'):
                logger.error(f"[jenkins:{vm_name}] Job cancelled in queue")
                return None
        except Exception as e:
            logger.warning(f"[jenkins:{vm_name}] Error checking queue: {e}")
        await asyncio.sleep(QUEUE_POLL_INTERVAL)

    logger.error(f"[jenkins:{vm_name}] Could not get build number after {config.JENKINS_QUEUE_TIMEOUT}s")
    return None


async def _wait_for_build_result(build_number: int, vm_name: str) -> bool:
    logger.info(f"[jenkins:{vm_name}] Waiting for build {build_number} (timeout={config.JENKINS_BUILD_TIMEOUT}s)")
    deadline = time.monotonic() + config.JENKINS_BUILD_TIMEOUT
    while time.monotonic() < deadline:
        try:
            info = await asyncio.to_thread(jenkins_trigger.get_build_info, build_number)
            if not info.get('building'):
                result = info.get('result')
                logger.info(f"[jenkins:{vm_name}] Build {build_number} finished: result={result}")
                return result == 'SUCCESS'
            logger.debug(f"[jenkins:{vm_name}] Build {build_number} still running...")
        except Exception as e:
            logger.warning(f"[jenkins:{vm_name}] Error checking build status: {e}")
        await asyncio.sleep(BUILD_POLL_INTERVAL)

    logger.error(f"[jenkins:{vm_name}] Build {build_number} timeout after {config.JENKINS_BUILD_TIMEOUT}s")
    return False


async def instance_exists(vm_id: str) -> bool:
    try:
        async with get_db() as db:
            return await get_instance(db, vm_id) is not None
    except Exception as e:
        logger.warning(f"[jenkins] Could not check whether instance {vm_id} still exists: {e}")
        return True


async def run_provisioning(vm_name: str, vm_ip: str, role: str, resume: bool = False) -> bool:
    """
    One provisioning attempt. With resume=True an existing build for this VM is reused:
    a running build is awaited, a successful one is accepted (restart recovery).
    """
    try:
        build_number = None
        if resume:
            build = await asyncio.to_thread(jenkins_trigger.find_build, vm_name, vm_ip)
            if build and build.get('building'):
                logger.info(f"[jenkins:{vm_name}] Resuming running build {build['number']}")
                build_number = build['number']
            elif build and build.get('result') == 'SUCCESS':
                logger.info(f"[jenkins:{vm_name}] Build {build['number']} already succeeded")
                return True

        if build_number is None:
            queue_number = await asyncio.to_thread(jenkins_trigger.queue_build, vm_name, vm_ip, role)
            logger.info(f"[jenkins:{vm_name}] Job queued: queue_number={queue_number}")
            build_number = await _wait_for_build_number(queue_number, vm_name, vm_ip)
            if build_number is None:
                return False
            logger.info(f"[jenkins:{vm_name}] Job started: build_number={build_number}")

        return await _wait_for_build_result(build_number, vm_name)

    except Exception as e:
        logger.error(f"[jenkins:{vm_name}] Trigger error: {e}")
        return False


class JenkinsMonitor:

    def __init__(self):
        self.active_jobs: dict[str, asyncio.Task] = {}
        self.max_retries = config.JENKINS_MAX_RETRIES
        self.retry_delay = config.JENKINS_RETRY_DELAY

    def is_monitoring(self, vm_id: str) -> bool:
        return vm_id in self.active_jobs

    def start_monitoring(self, vm_id: str, vm_name: str, vm_ip: str, role: str, resume: bool = False):
        """Start background monitoring task for Jenkins job"""
        if vm_id in self.active_jobs:
            logger.warning(f"[jenkins:{vm_name}] Already being monitored")
            return

        task = asyncio.create_task(self._monitor_job(vm_id, vm_name, vm_ip, role, resume))
        self.active_jobs[vm_id] = task
        logger.info(f"[jenkins:{vm_name}] Started provisioning monitoring: role={role}, ip={vm_ip}")

    def cancel(self, vm_id: str):
        """Stop provisioning a VM that is being deleted (it is not marked failed)"""
        task = self.active_jobs.get(vm_id)
        if task is not None:
            task.cancel()

    async def stop(self):
        tasks = list(self.active_jobs.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _mark_provisioned(self, vm_id: str, vm_name: str, attempts: int = 6):
        """
        Retried: if this write is lost, the healthy VM looks stuck in provisioning
        and the watchdog deletes it after PROVISION_HARD_TIMEOUT_MINUTES.
        """
        for attempt in range(1, attempts + 1):
            try:
                async with get_db() as db:
                    await update_instance(
                        db,
                        vm_id,
                        {"provisioned": True, "provisioned_at": datetime.now(timezone.utc)}
                    )
                return
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if attempt == attempts:
                    raise
                logger.warning(f"[jenkins:{vm_name}] Could not mark as provisioned ({e}), retrying")
                await asyncio.sleep(min(5 * attempt, 30))

    async def _monitor_job(self, vm_id: str, vm_name: str, vm_ip: str, role: str, resume: bool):
        """Monitor Jenkins job with retries"""
        attempt = 0
        jenkins_success = False
        cancelled = False
        gone = False

        try:
            while attempt < self.max_retries and not jenkins_success:
                attempt += 1

                if attempt > 1:
                    logger.warning(
                        f"[jenkins:{vm_name}] Retry attempt {attempt}/{self.max_retries} "
                        f"after {self.retry_delay}s delay"
                    )
                    await asyncio.sleep(self.retry_delay)

                if not await instance_exists(vm_id):
                    logger.warning(f"[jenkins:{vm_name}] The instance no longer exists, provisioning stopped")
                    gone = True
                    break

                logger.info(
                    f"[jenkins:{vm_name}] Starting provisioning job: "
                    f"attempt={attempt}/{self.max_retries}, ip={vm_ip}, role={role}"
                )
                jenkins_success = await run_provisioning(vm_name, vm_ip, role, resume=resume and attempt == 1)

                if jenkins_success:
                    logger.info(f"[jenkins:{vm_name}] Provisioning completed successfully on attempt {attempt}")
                    await self._mark_provisioned(vm_id, vm_name)
                elif attempt < self.max_retries:
                    logger.warning(f"[jenkins:{vm_name}] Attempt {attempt} failed, will retry")
                else:
                    logger.error(
                        f"[jenkins:{vm_name}] All {self.max_retries} attempts failed, "
                        f"VM will remain unprovisioned"
                    )

        except asyncio.CancelledError:
            # Shutdown: the instance stays unprovisioned and is resumed after restart
            cancelled = True
            raise
        except Exception as e:
            logger.exception(f"[jenkins:{vm_name}] Exception on attempt {attempt}: {e}")

        finally:
            self.active_jobs.pop(vm_id, None)

            if jenkins_success:
                logger.info(f"[jenkins:{vm_name}] Monitoring completed - SUCCESS")
            elif not (cancelled or gone):
                # Mark as failed so controller excludes it from capacity count
                # and scaling rules re-evaluate without this instance
                logger.error(f"[jenkins:{vm_name}] Monitoring completed - FAILED after {attempt} attempts")
                try:
                    async with get_db() as db:
                        await update_instance(db, vm_id, {"status": "failed"})
                except Exception as e:
                    logger.error(f"[jenkins:{vm_name}] Could not mark as failed: {e}")
