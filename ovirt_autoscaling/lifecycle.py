"""
The lifecycle of an instance, with the names of AWS Auto Scaling.

    Pending -> [Pending:Wait] -> InService
    InService -> [InService:TerminationNotice] -> Terminating -> [Terminating:Wait]
              -> Terminating:Proceed -> (deleted)

Pending:Wait and Terminating:Wait last while lifecycle hooks of the transition have actions that
are not completed. InService:TerminationNotice is the warning before a termination, like the
two minutes of a Spot interruption notice: the VM still works, and the termination can be
cancelled while the group needs the capacity again (not when it was requested via the API).
Terminating:Proceed: a Kubernetes node is drained, then the VM is deleted.

Instance.status keeps 'failed' (the watchdog deletes the instance) and 'terminating' (from the
termination notice on: the instance no longer counts towards the desired capacity).
"""

PENDING = "Pending"
PENDING_WAIT = "Pending:Wait"
IN_SERVICE = "InService"
TERMINATION_NOTICE = "InService:TerminationNotice"
TERMINATING = "Terminating"
TERMINATING_WAIT = "Terminating:Wait"
TERMINATING_PROCEED = "Terminating:Proceed"
STATES = (PENDING, PENDING_WAIT, IN_SERVICE, TERMINATION_NOTICE, TERMINATING, TERMINATING_WAIT,
          TERMINATING_PROCEED)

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
