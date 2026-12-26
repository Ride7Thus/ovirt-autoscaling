"""
The lifecycle of an instance, with the names of AWS Auto Scaling.

    Pending -> [Pending:Wait] -> InService
    InService -> [InService:TerminationNotice] -> Terminating -> [Terminating:Wait]
              -> Terminating:Proceed -> (deleted)
    InService -> [EnteringStandby] -> Standby -> Pending -> InService
    InService -> [Detaching] -> (detached)

Pending:Wait and Terminating:Wait last while lifecycle hooks of the transition have actions that
are not completed. InService:TerminationNotice is the warning before a termination, like the
two minutes of a Spot interruption notice: the VM still works, and the termination can be
cancelled while the group needs the capacity again (not when it was requested via the API).
In Terminating the members of the load balancer pools stop taking new connections
(admin_state_up false) and the deregistration delay runs; then the terminating hooks.
Terminating:Proceed: a Kubernetes node is drained, then the VM is deleted, then its pool members.
EnteringStandby and Detaching last the deregistration delay as well; without load balancers the
instance is in Standby (or detached) right away.

Instance.status keeps 'failed' (the watchdog deletes the instance), 'terminating' (from the
termination notice on), 'standby' and 'detaching': such instances do not count towards the
desired capacity.
"""

PENDING = "Pending"
PENDING_WAIT = "Pending:Wait"
IN_SERVICE = "InService"
TERMINATION_NOTICE = "InService:TerminationNotice"
TERMINATING = "Terminating"
TERMINATING_WAIT = "Terminating:Wait"
TERMINATING_PROCEED = "Terminating:Proceed"
ENTERING_STANDBY = "EnteringStandby"
STANDBY = "Standby"
DETACHING = "Detaching"
STATES = (PENDING, PENDING_WAIT, IN_SERVICE, TERMINATION_NOTICE, TERMINATING, TERMINATING_WAIT,
          TERMINATING_PROCEED, ENTERING_STANDBY, STANDBY, DETACHING)

# Instance.status set by the controller (otherwise the status of the VM); NOT_SERVING ones do
# not count towards the desired capacity
FAILED_STATUS = "failed"
TERMINATING_STATUS = "terminating"
STANDBY_STATUS = "standby"
DETACHING_STATUS = "detaching"
NOT_SERVING = (FAILED_STATUS, TERMINATING_STATUS, STANDBY_STATUS, DETACHING_STATUS)

# Health of an instance (AWS HealthStatus): an unhealthy instance in service is replaced
HEALTHY = "Healthy"
UNHEALTHY = "Unhealthy"
HEALTH_STATUSES = (HEALTHY, UNHEALTHY)
# health_check_type of a group: 'ovirt' (the status of the VM, like the EC2 status checks) or
# 'lb' (the VM, and the members of its load balancer pools)
HEALTH_CHECK_OVIRT = "ovirt"
HEALTH_CHECK_LB = "lb"
HEALTH_CHECK_TYPES = (HEALTH_CHECK_OVIRT, HEALTH_CHECK_LB)

# Transitions of lifecycle hooks
LAUNCHING = "autoscaling:EC2_INSTANCE_LAUNCHING"
TERMINATING_TRANSITION = "autoscaling:EC2_INSTANCE_TERMINATING"
TRANSITIONS = (LAUNCHING, TERMINATING_TRANSITION)

# Results of lifecycle actions: ABANDON of a launch terminates the instance; of a termination
# it only skips the other hooks
CONTINUE = "CONTINUE"
ABANDON = "ABANDON"
RESULTS = (CONTINUE, ABANDON)

# AWS: a lifecycle action lasts at most 100 heartbeat timeouts or 48 hours
MAX_GLOBAL_TIMEOUT = 48 * 3600
GLOBAL_TIMEOUT_FACTOR = 100

# Events of the group notifications (AWS notification configurations, and the termination
# warning, which AWS sends for Spot instances through EventBridge)
LAUNCH = "autoscaling:EC2_INSTANCE_LAUNCH"
LAUNCH_ERROR = "autoscaling:EC2_INSTANCE_LAUNCH_ERROR"
TERMINATE = "autoscaling:EC2_INSTANCE_TERMINATE"
TERMINATE_ERROR = "autoscaling:EC2_INSTANCE_TERMINATE_ERROR"
TERMINATION_WARNING = "autoscaling:EC2_INSTANCE_TERMINATION_WARNING"
TERMINATION_WARNING_CANCELLED = "autoscaling:EC2_INSTANCE_TERMINATION_WARNING_CANCELLED"
TEST_NOTIFICATION = "autoscaling:TEST_NOTIFICATION"
EVENTS = (LAUNCH, LAUNCH_ERROR, TERMINATE, TERMINATE_ERROR, TERMINATION_WARNING, TERMINATION_WARNING_CANCELLED)

# Scaling activities
ACTIVITY_LAUNCH = "launch"
ACTIVITY_TERMINATE = "terminate"
ACTIVITY_DETACH = "detach"
ACTIVITY_ENTER_STANDBY = "enter_standby"
ACTIVITY_EXIT_STANDBY = "exit_standby"
ACTIVITIES = (ACTIVITY_LAUNCH, ACTIVITY_TERMINATE, ACTIVITY_DETACH, ACTIVITY_ENTER_STANDBY, ACTIVITY_EXIT_STANDBY)
IN_PROGRESS = "InProgress"
SUCCESSFUL = "Successful"
FAILED = "Failed"
CANCELLED = "Cancelled"


def initial_state(status: str | None, provisioned: bool) -> str:
    """The state of an instance written before lifecycle states existed (migration, 1.x import)"""
    if (status or "").lower() == "terminating":
        return TERMINATING_PROCEED
    return IN_SERVICE if provisioned else PENDING


def global_timeout(heartbeat_timeout: int) -> int:
    return min(GLOBAL_TIMEOUT_FACTOR * heartbeat_timeout, MAX_GLOBAL_TIMEOUT)
