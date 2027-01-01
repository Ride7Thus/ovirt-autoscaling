"""
Disks of deleted VMs, like DeleteOnTermination in AWS: only the disks a VM was created with go
with it; the ones attached later (by hand, by a CSI driver) are detached and stay in oVirt.
"""
import asyncio
from types import SimpleNamespace

import ovirtsdk4 as sdk
import ovirtsdk4.types as types

from ovirt_autoscaling import config, lifecycle
from ovirt_autoscaling.db import crud
from ovirt_autoscaling.db import lifecycle_crud as lc
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.ovirt import OVirtClient, OwnDisks, VmNotFound
from tests.conftest import make_controller, make_group, make_instance, requires_db, run_with_db, settle


# ---------------------------------------------------------------------------
# The controller: the disks recorded at creation, passed to every deletion
# ---------------------------------------------------------------------------

async def launch_one(controller, group):
    await controller.evaluate_and_scale(str(group.id))
    await settle(controller)
    async with get_db() as db:
        (inst,) = await crud.get_instances_by_group(db, group.id)
    return inst


async def terminate_activity(group):
    async with get_db() as db:
        return [a for a in await lc.list_activities(db, group.id) if a.activity == lifecycle.ACTIVITY_TERMINATE]


@requires_db
def test_a_disk_attached_later_stays_when_the_vm_is_force_deleted():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
        controller = make_controller()
        controller.is_leader = True
        inst = await launch_one(controller, group)
        vm = str(inst.instance_id)
        (boot,) = inst.disk_ids
        controller.ovirt.attach_disk(vm, "pvc-disk", "pvc-0a1b")

        async with get_db() as db:
            await crud.request_instance_termination(db, inst.instance_id, "immediate", False)
        await controller._schedule_requested_terminations()
        await settle(controller)

        assert controller.ovirt.destroyed == [vm]
        assert controller.ovirt.owns[vm] == OwnDisks(ids=frozenset([boot]))
        assert controller.ovirt.deleted_disks == [boot]
        assert controller.ovirt.kept_disks == ["pvc-disk"]
        (activity,) = await terminate_activity(group)
        assert activity.status == lifecycle.SUCCESSFUL
        assert "pvc-0a1b (pvc-disk)" in activity.status_message
        # the oVirt event names the kept disk too; it is not linked to the VM, which is gone
        (deleted,) = [e for e in controller.ovirt.events if "deleted via API" in e]
        assert "pvc-0a1b (pvc-disk)" in deleted and controller.ovirt.event_vms[deleted] is None
        (ready,) = [e for e in controller.ovirt.events if "is in service at" in e]
        assert controller.ovirt.event_vms[ready] == vm

    run_with_db(scenario)


@requires_db
def test_every_disk_of_a_template_with_two_goes_with_the_vm():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
        controller = make_controller()
        controller.is_leader = True
        controller.ovirt.template_disks = ("disk1", "disk2")
        inst = await launch_one(controller, group)
        assert len(inst.disk_ids) == 2

        async with get_db() as db:
            await crud.request_instance_termination(db, inst.instance_id, "immediate", False)
        await controller._schedule_requested_terminations()
        await settle(controller)

        assert sorted(controller.ovirt.deleted_disks) == sorted(inst.disk_ids)
        assert controller.ovirt.kept_disks == []
        (activity,) = await terminate_activity(group)
        assert activity.status_message is None

    run_with_db(scenario)


@requires_db
def test_a_vm_whose_disk_cannot_be_detached_stays_and_the_next_attempt_deletes_it():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
        controller = make_controller()
        controller.is_leader = True
        inst = await launch_one(controller, group)
        vm = str(inst.instance_id)
        controller.ovirt.attach_disk(vm, "data", "data-disk")
        async with get_db() as db:
            await crud.mark_autoscaling_group_for_deletion(db, group.id)

        controller.ovirt.detach_ok = False
        await controller.delete_group(str(group.id))
        await controller.delete_group(str(group.id))
        await settle(controller)
        assert vm in controller.ovirt.vms and controller.ovirt.destroyed == []
        async with get_db() as db:
            assert await crud.get_instance(db, vm) is not None
        # one warning in the oVirt events of the VM with the error, not one each attempt
        (warning,) = [e for e in controller.ovirt.events if "could not be deleted" in e]
        assert "409" in warning and controller.ovirt.event_vms[warning] == vm

        controller.ovirt.detach_ok = True
        await controller.delete_group(str(group.id))
        await settle(controller)
        assert controller.ovirt.destroyed == [vm]
        assert controller.ovirt.kept_disks == ["data"]
        assert any("data-disk (data)" in e for e in controller.ovirt.events)
        assert f"{vm}:delete" not in controller.notifier._last_sent
        async with get_db() as db:
            assert await crud.get_autoscaling_group(db, group.id) is None

    run_with_db(scenario)


@requires_db
def test_a_vm_that_failed_to_launch_and_stays_is_an_error_event_of_the_vm():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
        controller = make_controller()
        controller.is_leader = True

        async def no_disk_list(ovirt_id):
            raise RuntimeError("engine unreachable")

        controller.ovirt.get_vm_disk_ids = no_disk_list
        controller.ovirt.detach_ok = False  # no known disk: every disk is detached, and that fails
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        (vm,) = controller.ovirt.vms
        assert controller.ovirt.destroyed == []
        (error,) = [e for e in controller.ovirt.events if "could not be deleted" in e]
        assert "delete it by hand" in error and "409" in error
        assert controller.ovirt.event_vms[error] == vm

    run_with_db(scenario)


@requires_db
def test_disks_left_by_the_engine_are_deleted_once_the_storage_is_back():
    """The engine deletes a VM whose storage domain is down without its disks and answers 400"""
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
        controller = make_controller()
        controller.is_leader = True
        inst = await launch_one(controller, group)
        vm = str(inst.instance_id)
        (boot,) = inst.disk_ids
        controller.ovirt.attach_disk(vm, "pvc-disk", "pvc-0a1b")
        async with get_db() as db:
            await crud.request_instance_termination(db, inst.instance_id, "immediate", False)

        async def attempt():
            await controller._schedule_requested_terminations()
            await settle(controller)
            async with get_db() as db:
                return await crud.get_instance(db, vm)

        controller.ovirt.storage_ok = False
        assert await attempt() is not None and vm not in controller.ovirt.vms
        # the VM is gone, its row stays: it names the disk. Neither does the search for gone VMs drop it
        assert await attempt() is not None
        await controller.cleanup_orphaned_instances()
        await settle(controller)
        assert await attempt() is not None
        assert controller.ovirt.left_disks == {boot}
        (warning,) = [e for e in controller.ovirt.events if "but not its disks" in e]
        assert "not active" in warning and controller.ovirt.event_vms[warning] is None

        controller.ovirt.storage_ok = True
        assert await attempt() is None
        assert controller.ovirt.deleted_disks == [boot] and controller.ovirt.kept_disks == ["pvc-disk"]
        (activity,) = await terminate_activity(group)
        assert activity.status == lifecycle.SUCCESSFUL and "pvc-0a1b (pvc-disk)" in activity.status_message

    run_with_db(scenario)


@requires_db
def test_the_replacement_does_not_wait_for_the_disks_of_the_deleted_vm():
    """Neither after a deletion by the service nor after one outside it, in a profile of one VM"""
    async def scenario(outside):
        async with get_db() as db:
            group = await make_group(db, desired=1, max_size=1, scaling_mode="manual", vm_cpu=2, vm_ram=4,
                                     cpu_max=2, ram_max=4)
        controller = make_controller()
        controller.is_leader = True
        ovirt = controller.ovirt
        old = await launch_one(controller, group)
        vm = str(old.instance_id)
        ovirt.storage_ok = False
        if outside:
            ovirt.left_disks.update(ovirt.disks.pop(vm))
            ovirt.vms.pop(vm)
            await controller.cleanup_orphaned_instances()
        else:
            async with get_db() as db:
                await crud.mark_instance_draining(db, vm)
        # the first deletion is answered with an error, the next one finds the VM gone
        for _ in range(3):
            await settle(controller)
            await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        async with get_db() as db:
            rows = {str(i.instance_id): i for i in await crud.get_instances_by_group(db, group.id)}
        assert len(rows) == 2 and rows.pop(vm).status == "terminating"
        (new,) = rows
        assert set(ovirt.vms) == {new} and ovirt.left_disks == set(old.disk_ids)

        ovirt.storage_ok = True
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        async with get_db() as db:
            assert [str(i.instance_id) for i in await crud.get_instances_by_group(db, group.id)] == [new]
        assert ovirt.deleted_disks == old.disk_ids and not controller._vm_gone
        (activity,) = await terminate_activity(group)
        assert activity.status == lifecycle.SUCCESSFUL
        if outside:
            assert activity.cause == "The VM is gone from oVirt"

    run_with_db(lambda: scenario(False))
    run_with_db(lambda: scenario(True))


@requires_db
def test_a_vm_gone_during_its_launch_leaves_no_disk():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
        controller = make_controller()
        controller.is_leader = True
        ovirt = controller.ovirt
        ovirt.storage_ok = False

        async def gone(ovirt_id, ctx):
            ovirt.left_disks.update(ovirt.disks.pop(str(ovirt_id), {}))
            ovirt.vms.pop(str(ovirt_id), None)
            raise VmNotFound(ovirt_id)

        ovirt.wait_until_created = gone
        inst = await launch_one(controller, group)
        assert inst.status == "failed" and ovirt.left_disks == set(inst.disk_ids)

        ovirt.storage_ok = True
        controller._spawn_delete(group.name, str(inst.instance_id), "vm", reason="failed provisioning",
                                 group_id=str(group.id))
        await settle(controller)
        assert ovirt.left_disks == set() and ovirt.deleted_disks == inst.disk_ids
        async with get_db() as db:
            assert await crud.get_instance(db, str(inst.instance_id)) is None

    run_with_db(scenario)


@requires_db
def test_an_instance_of_before_the_disk_ids_is_judged_by_its_template():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1)
            version = await crud.get_launch_template_version(db, group.launch_template_id, 1)
            old = await make_instance(db, group, launch=(group.launch_template_id, 1))
            unknown = await make_instance(db, group)
        controller = make_controller()

        assert await controller._own_disks(str(old.instance_id)) == OwnDisks(template_id=str(version.template_id))
        assert await controller._own_disks(str(unknown.instance_id)) == OwnDisks()
        assert await controller._own_disks("2b0c5a9e-0000-4000-8000-000000000000") == OwnDisks()

    run_with_db(scenario)


# ---------------------------------------------------------------------------
# The client: what is detached before remove()
# ---------------------------------------------------------------------------

def disk(name, shareable=False, storage=types.DiskStorageType.IMAGE):
    return SimpleNamespace(name=name, alias=None, shareable=shareable, storage_type=storage)


class FakeDiskApi:
    """The services destroy_vm uses on a VM that is down, recording the calls"""

    def __init__(self, disks: dict, template: dict | None = None, fail_detach=None):
        self.disks = dict(disks)              # disk id -> disk attached to the VM
        self.template = template              # disk id -> disk of the template; None: no template
        self.fail_detach = fail_detach
        self.calls = []

    def _detach(self, disk_id, detach_only):
        if disk_id == self.fail_detach:
            raise sdk.Error("Cannot detach Virtual Disk")
        self.calls.append(("detach", disk_id, detach_only))

    def _template_service(self, template_id):
        def attachments():
            if self.template is None:
                raise sdk.NotFoundError("no template")
            return [SimpleNamespace(disk=SimpleNamespace(id=d)) for d in self.template]
        return SimpleNamespace(disk_attachments_service=lambda: SimpleNamespace(list=attachments))

    def system_service(self):
        everything = {**(self.template or {}), **self.disks}
        vm_service = SimpleNamespace(
            get=lambda: SimpleNamespace(id="vm-1", status=types.VmStatus.DOWN),
            remove=lambda: self.calls.append(("remove",)),
            disk_attachments_service=lambda: SimpleNamespace(
                list=lambda: [SimpleNamespace(id=d, disk=SimpleNamespace(id=d)) for d in self.disks],
                attachment_service=lambda aid: SimpleNamespace(
                    remove=lambda detach_only=None: self._detach(aid, detach_only))),
        )
        return SimpleNamespace(
            vms_service=lambda: SimpleNamespace(vm_service=lambda vid: vm_service),
            disks_service=lambda: SimpleNamespace(disk_service=lambda did: SimpleNamespace(
                get=lambda: everything[did])),
            templates_service=lambda: SimpleNamespace(template_service=self._template_service),
        )


def destroy(api, own):
    client = OVirtClient()

    async def run(fn, *args, retry=True):
        return fn(api, *args)

    client._run = run
    detached = []
    removed = asyncio.run(client.destroy_vm("vm-1", "[test]", own, detached))
    api.delete_errors = client.delete_errors
    return removed, detached


def test_the_disks_the_vm_was_created_with_go_and_the_others_are_detached_first():
    api = FakeDiskApi({"boot": disk("tmpl_Disk1"), "pvc": disk("pvc-1"), "lun": disk("lun", storage="lun")})
    removed, detached = destroy(api, OwnDisks(ids=frozenset(["boot"])))
    assert removed
    assert api.calls == [("detach", "pvc", True), ("detach", "lun", True), ("remove",)]
    assert detached == [("pvc", "pvc-1"), ("lun", "lun")]


def test_without_a_known_disk_every_disk_is_detached():
    api = FakeDiskApi({"boot": disk("tmpl_Disk1")})
    removed, detached = destroy(api, None)
    assert removed and api.calls == [("detach", "boot", True), ("remove",)]


def test_a_failed_detach_leaves_the_vm():
    api = FakeDiskApi({"boot": disk("tmpl_Disk1"), "a": disk("a"), "b": disk("b")}, fail_detach="b")
    removed, detached = destroy(api, OwnDisks(ids=frozenset(["boot"])))
    assert not removed
    assert ("remove",) not in api.calls
    assert detached == [("a", "a")]  # reported once the VM is deleted
    assert "Cannot detach Virtual Disk" in api.delete_errors["vm-1"]  # for the oVirt event of the caller


def test_a_vm_of_before_the_disk_ids_keeps_what_is_not_surely_a_template_disk():
    template = {"t1": disk("tmpl_Disk1"), "t2": disk("tmpl_Disk2"), "t3": disk("tmpl_Disk3")}
    api = FakeDiskApi({
        "boot": disk("tmpl_Disk1"),                                       # a clone: goes
        "dup1": disk("tmpl_Disk2"), "dup2": disk("tmpl_Disk2"),           # two of a name: both stay
        "shared": disk("tmpl_Disk3", shareable=True),                     # shareable: stays
        "pvc": disk("pvc-1"),                                             # not a template name: stays
    }, template=template)
    removed, detached = destroy(api, OwnDisks(template_id="tmpl"))
    assert removed
    assert sorted(d for d, _ in detached) == ["dup1", "dup2", "pvc", "shared"]
    assert api.calls[-1] == ("remove",)


# ---------------------------------------------------------------------------
# The client: what is left of the disks once the VM is deleted
# ---------------------------------------------------------------------------

ILLEGAL, LOCKED, OK = types.DiskStatus.ILLEGAL, types.DiskStatus.LOCKED, types.DiskStatus.OK


class FakeLeftDisks:
    """Disks of a deleted VM: id -> the statuses it has one read after another, then it is gone"""

    def __init__(self, disks: dict, remove=None):
        self.disks = {d: list(statuses) for d, statuses in disks.items()}
        self.remove = remove or (lambda disk_id: None)
        self.removed = []

    def _get(self, disk_id):
        if not self.disks.get(disk_id):
            raise sdk.NotFoundError("")
        return SimpleNamespace(status=self.disks[disk_id].pop(0))

    def _remove(self, disk_id):
        self.removed.append(disk_id)
        self.remove(disk_id)

    def system_service(self):
        return SimpleNamespace(disks_service=lambda: SimpleNamespace(disk_service=lambda d: SimpleNamespace(
            get=lambda: self._get(d), remove=lambda: self._remove(d))))


def delete_left(api, monkeypatch, ids=("boot", "data"), client=None):
    monkeypatch.setattr(config, "OVIRT_VM_READY_INTERVAL", 0.001)
    client = client or OVirtClient()

    async def run(fn, *args, retry=True):
        return fn(api, *args)

    client._run = run
    own = OwnDisks(ids=frozenset(ids) if ids is not None else None)
    return asyncio.run(client.delete_own_disks("vm-1", "[test]", own)), client.delete_errors.get("vm-1")


def test_a_disk_the_engine_left_is_deleted_and_waited_for(monkeypatch):
    api = FakeLeftDisks({"boot": [ILLEGAL, LOCKED, LOCKED], "data": [LOCKED]})
    assert delete_left(api, monkeypatch) == (True, None)
    assert api.removed == ["boot"] and api.disks == {"boot": [], "data": []}


def test_a_disk_detached_by_hand_before_stays(monkeypatch):
    api = FakeLeftDisks({"boot": [OK]})
    assert delete_left(api, monkeypatch) == (True, None)
    assert api.removed == []


def test_a_disk_that_cannot_be_deleted_is_tried_again_later(monkeypatch):
    def refuse(disk_id):
        raise sdk.Error("The relevant Storage Domain is inaccessible")

    done, error = delete_left(FakeLeftDisks({"boot": [ILLEGAL]}, refuse), monkeypatch)
    assert not done and "boot" in error and "inaccessible" in error
    # accepted, but the task of the engine failed: not asked again at once
    api = FakeLeftDisks({"boot": [ILLEGAL, LOCKED, ILLEGAL]})
    done, error = delete_left(api, monkeypatch)
    assert not done and "could not delete disk boot" in error and api.removed == ["boot"]


def test_the_disks_found_by_the_template_are_remembered_for_the_next_attempt(monkeypatch):
    client = OVirtClient()
    api = FakeDiskApi({"boot": disk("tmpl_Disk1"), "pvc": disk("pvc-1")}, template={"t1": disk("tmpl_Disk1")})
    client._detach_foreign_disks_sync(api, "vm-1", OwnDisks(template_id="tmpl"), [])
    left = FakeLeftDisks({"boot": [ILLEGAL], "pvc": [ILLEGAL]})
    assert delete_left(left, monkeypatch, ids=None, client=client) == (True, None)
    assert left.removed == ["boot"] and client._own_found == {}


def test_a_vm_of_before_the_disk_ids_whose_template_is_gone_keeps_every_disk():
    api = FakeDiskApi({"boot": disk("tmpl_Disk1")}, template=None)
    removed, detached = destroy(api, OwnDisks(template_id="tmpl"))
    assert removed and detached == [("boot", "tmpl_Disk1")]
