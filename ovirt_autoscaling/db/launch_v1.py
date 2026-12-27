"""
Launch templates for groups made before there were launch templates: the migration that adds
them and `db import` of a 1.x database give every group a launch template of its own with one
version, v1, that launches what the group launched (its template, vm_cpu and vm_ram).

Plain dicts only: a migration must not depend on the models of a later release.
"""
import uuid

DESCRIPTION = "Made from group {name} when launch templates were introduced"


def launch_templates_for(groups: list[dict], taken: set[str] | None = None):
    """
    groups: dicts with id, name, template_id and, optionally, vm_cpu and vm_ram.

    Returns (launch_template rows, launch_template_version rows, {group id: launch template id}).
    A launch template is named after its group; a name that is taken gets the start of the
    group id appended. Names are compared like MySQL does by default (case and trailing spaces
    ignored), so the unique name of launch templates holds on every database.
    """
    def key(name: str) -> str:
        return name.rstrip(" ").casefold()

    taken = {key(name) for name in taken or ()}
    templates, versions, by_group = [], [], {}
    for group in groups:
        name = group["name"]
        if key(name) in taken:
            name = f"{name[:246]}-{str(group['id'])[:8]}"
        taken.add(key(name))
        template_id = uuid.uuid4()
        templates.append({
            "id": template_id,
            "name": name,
            "description": DESCRIPTION.format(name=group["name"]),
            "default_version": 1,
            "latest_version": 1,
        })
        versions.append({
            "id": uuid.uuid4(),
            "launch_template_id": template_id,
            "version_number": 1,
            "description": None,
            "template_id": group["template_id"],
            "cpu": group.get("vm_cpu"),
            "memory_gb": group.get("vm_ram"),
            "vnic_profiles": [],
            "custom_properties": [],
            "tags": {},
        })
        by_group[group["id"]] = template_id
    return templates, versions, by_group
