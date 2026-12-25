"""
Short synchronous calls to the Jenkins provisioning job (python-jenkins).
Waiting for queue items and builds is done asynchronously in jenkins_monitor.py,
so no worker thread is blocked while a build runs.
"""
import logging

import jenkins

import config

logger = logging.getLogger(__name__)


def _server() -> jenkins.Jenkins:
    return jenkins.Jenkins(config.JENKINS_URL, username=config.JENKINS_USER, password=config.JENKINS_TOKEN, timeout=10)


def _is_missing(e: Exception) -> bool:
    """python-jenkins reports a 404 of a queue item or build as JenkinsException('... does not exist')"""
    return isinstance(e, jenkins.NotFoundException) or (
        isinstance(e, jenkins.JenkinsException) and "does not exist" in str(e)
    )


def build_parameters(vm_name: str, vm_ip: str, role: str) -> dict:
    parameters = {
        'VM_NAMES': vm_name,
        'VM_IPS': vm_ip,
        'LOCATION': config.LOCATION,
        'ROLE': role,
        'ENVIRONMENT': config.ENVIRONMENT
    }
    # Unset values would reach the job as the string "None"; let the job defaults apply instead
    return {key: value for key, value in parameters.items() if value is not None}


def build_params(build_info: dict) -> dict:
    """Parameters of a build from its JSON (ParametersAction)"""
    for action in build_info.get('actions') or []:
        if isinstance(action, dict) and action.get('parameters'):
            return {p.get('name'): p.get('value') for p in action['parameters'] if isinstance(p, dict)}
    return {}


def is_build_for(build_info: dict, vm_name: str, vm_ip: str) -> bool:
    params = build_params(build_info)
    return params.get('VM_NAMES') == vm_name and params.get('VM_IPS') == vm_ip


def queue_build(vm_name: str, vm_ip: str, role: str) -> int:
    """Queue the provisioning job; returns the queue item number"""
    server = _server()
    if not server.job_exists(config.JOB_NAME):
        raise RuntimeError(f"Jenkins job '{config.JOB_NAME}' not found")

    logger.info(
        f"[jenkins:{vm_name}] Triggering provisioning job {config.JOB_NAME}: "
        f"ip={vm_ip}, location={config.LOCATION}, role={role}, env={config.ENVIRONMENT}"
    )
    return server.build_job(config.JOB_NAME, build_parameters(vm_name, vm_ip, role))


def get_queue_item(queue_number: int) -> dict | None:
    """Queue item JSON, or None when Jenkins no longer knows it"""
    try:
        return _server().get_queue_item(queue_number)
    except jenkins.JenkinsException as e:
        if _is_missing(e):
            return None
        raise


def get_build_info(build_number: int) -> dict:
    return _server().get_build_info(config.JOB_NAME, build_number)


def find_build(vm_name: str, vm_ip: str, depth: int | None = None) -> dict | None:
    """
    The most recent build of the provisioning job started for this VM, found by its
    VM_NAMES/VM_IPS parameters. Used when the queue item is gone and after a restart.
    """
    depth = depth or config.JENKINS_BUILD_LOOKUP_DEPTH
    server = _server()
    last_build = server.get_job_info(config.JOB_NAME).get('lastBuild')
    if not last_build:
        return None

    last_number = last_build['number']
    for number in range(last_number, max(last_number - depth, 0), -1):
        try:
            info = server.get_build_info(config.JOB_NAME, number)
        except jenkins.JenkinsException as e:
            if _is_missing(e):
                continue  # discarded build
            raise
        if is_build_for(info, vm_name, vm_ip):
            return info
    return None


if __name__ == "__main__":
    import asyncio
    import sys

    from jenkins_monitor import run_provisioning

    logging.basicConfig(level=logging.INFO)
    if len(sys.argv) >= 4:
        ok = asyncio.run(run_provisioning(sys.argv[1], sys.argv[2], sys.argv[3]))
        sys.exit(0 if ok else 1)
    print("Usage: jenkins_trigger.py <VM_NAME> <VM_IP> <ROLE>")
    sys.exit(1)
