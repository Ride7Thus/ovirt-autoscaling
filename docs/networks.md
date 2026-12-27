# Networks and security groups of a group

In AWS the subnets of a group (`VPCZoneIdentifier`) override the subnet of its launch template.
Security groups live in the launch template, and those of a running instance can change
(`ModifyInstanceAttribute`). Here a group names its NICs, the network of each and the security
groups of ovirt-provider-ovn for their ports. Running VMs get changed security groups at once.

```json
"network_interfaces": [
  {"nic": "nic1", "network_id": "<engine network>", "security_group_ids": ["<id>", "<id>"]}
]
```

- `nic`: a NIC of the template or of the launch template version, or a new one (added as
  virtio).
- `network_id`: an engine network attached to the cluster the VMs are launched in.
- `security_group_ids`: one or more security groups of ovirt-provider-ovn. They are allowed only
  on an external network of the provider that has port security. If not given, the port gets the
  provider's default group. An empty list is refused.

## The vNIC profiles of a group

For each NIC the service keeps a vNIC profile of its own on that network:

| | |
|---|---|
| name | `asg-<group>-<nic>` (`asg-<group id>-<nic>` when longer than 256 characters) |
| description | `managed by ovirt-autoscaling, group <group id>` |
| custom property `SecurityGroups` | the security groups, comma separated; not set when the NIC has none |
| network filter | none on an external network, as WebAdmin makes such a profile; the default of the engine on other networks |

The network filter matters on an external network. Without an explicit "no filter" the engine
gives a new profile its default filter, `vdsm-no-mac-spoofing`. libvirt refuses that filter on
the Open vSwitch port of an OVN network, and the VM does not start: `filterref is not supported
for network interfaces with virtualport type openvswitch`. The controller therefore makes these
profiles without a filter. It also removes the filter from a profile of the group that has one.

New VMs get this profile on the NIC instead of the profile of the launch template version. The
instance records it (`vnic_profile_ids` of `GET /v2/instances`). `GET
/v2/groups/{id}/vnic-profiles` lists the profiles of a group, the current ones and the former
ones still in use.

The engine passes the `SecurityGroups` of the profile to the provider:
- when it creates the port (`BaseNetworkProviderProxy`);
- at every start of the VM and every plug of the vNIC;
- not on a migration.

### What the controller keeps

On every cycle the controller makes sure that:
- the profiles exist;
- their name follows a rename of the group;
- their description and security groups are as the group says. A change made in WebAdmin is set
  back.

| Change of the group | What happens |
|---|---|
| security groups | The profile is updated (the engine allows this on a profile in use). The ports of the running VMs get the groups at once (`PUT /v2.0/ports/{id}` of the provider, the port found by `device_id` = the vNIC). |
| security groups removed (`null`) | The profile loses the property. The ports keep their groups until the VM starts again. |
| network | The engine does not let a profile in use change its network. A new profile is made on the new network for new VMs. The VMs on the former one are no longer current: an instance refresh with `skip_matching` replaces exactly them. The former profile is removed once no VM of a group uses it (checked every `orphan-cleanup-interval`). A NIC back on a former network before that gets its former profile again, with the security groups of the group: the VMs still on it are current again. |
| NIC removed, or `network_interfaces: []` | New VMs get the profiles of the launch template again. The former profiles go like those of a former network. |
| group deleted | Its profiles are removed after its VMs. |

Every `[CONTROLLER] orphan-cleanup-interval` (300 s):
- the controller checks the security groups of all ports of the groups, so a change made at the
  provider by hand is set back;
- it tries again to remove the profiles no VM of a group uses. A detached VM may still use one;
  the engine refuses until it is gone.

### Checks when a group is saved

| Check | Answer |
|---|---|
| The network exists and is attached to the cluster of the launch template version | 422 |
| Security groups only on an external network | 422 |
| The provider has exactly one network with the name of the engine network (the engine names an imported network after the provider's), with port security | 422 |
| The security groups exist at the provider | 422 |
| `asg-<group>-<nic>` is free on the network, or is the group's own profile (also when the group is renamed) | 409 |
| The engine or the provider cannot be asked | 502 / 504 |

The provider is reached as for load balancers ([LOAD_BALANCING], see
[load-balancing.md](load-balancing.md#the-provider)). Its engine-setup configuration lets only
`admin@internal` change ports.

### Permits

The role `AutoscalingService` (`ovirt-autoscaling-setup engine-user`, see the README) has
`create_network_vnic_profile`, `configure_network_vnic_profile` and
`delete_network_vnic_profile`.

## Security groups and load balancers

OVN load balancers keep the address of the client. The security groups of the members must
therefore let in:
- the clients of the VIP;
- the source of the health monitor of the pool.

See also [load-balancing.md](load-balancing.md#security-groups-of-the-members).

## Metadata

`meta-data/security-groups` of EC2 is rendered by ovirt-ovn-metadata-agent itself (now always
`default`). It is not a branch a service of the host can provide. The names of the groups of the
port belong in the agent, which knows the port.
