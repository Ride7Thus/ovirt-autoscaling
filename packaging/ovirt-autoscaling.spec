# ovirt-autoscaling: auto scaling groups of oVirt VMs, API and controller, on the engine host.
#
#   ovirt-autoscaling-common  configuration, ovirt-autoscaling-setup, the prepare unit, the
#                             Apache proxy /ovirt-autoscaling-api/ and the service user (noarch)
#   ovirt-autoscaling         the service from a venv of python3.12
#   ovirt-ovn-metadata-agent-autoscaling
#                             for the hypervisors: the metadata of instances for
#                             ovirt-ovn-metadata-agent (noarch, python3 of the host)
#
# ovirt-autoscaling-container.spec builds -podman and -docker, which run the service image
# instead. The three conflict with each other and provide ovirt-autoscaling-service;
# `dnf swap` moves between them, the configuration stays with -common.
#
#   rpmbuild -ba --define 'as_version 2.0.0' [--define 'as_release 1'] [--define 'as_image ...'] ...
#
# Source1, the wheels of requirements.txt and of the package, is made by packaging/build-rpm.sh.

%{!?as_version: %global as_version 0.0.0}
%{!?as_release: %global as_release 1}
# the image ovirt-autoscaling-setup runs with the -podman/-docker packages
%{!?as_image: %global as_image ovirt-autoscaling:%{as_version}}
%global service ovirt-autoscaling
%global venv %{_libexecdir}/%{service}/venv
%global api_port 8098
%global hvpkg ovirt-ovn-metadata-agent-autoscaling
%global agent_lib %{_prefix}/lib/ovirt-ovn-metadata-agent
%global debug_package %{nil}
# the venv carries its own dependencies: no automatic provides or requires from it
%global __provides_exclude_from ^%{venv}/.*$
%global __requires_exclude_from ^%{venv}/.*$
%global __brp_mangle_shebangs_exclude_from ^%{venv}/.*$
# compiled in %%install with the paths of the installed venv
%global _python_bytecompile_extra 0

Name:           ovirt-autoscaling
Version:        %{as_version}
Release:        %{as_release}%{?dist}
Summary:        Auto scaling groups of oVirt VMs: API and controller
License:        GPLv2
URL:            https://github.com/Ride7Thus/ovirt-autoscaling
Source0:        %{name}-%{version}.tar.gz
Source1:        %{name}-wheels-%{version}.tar

BuildRequires:  python3.12
BuildRequires:  python3.12-pip
BuildRequires:  systemd-rpm-macros

Requires:       %{name}-common = %{version}-%{release}
Requires:       python3.12
# the oVirt SDK and pycurl of the venv are built against them
Requires:       libxml2
Requires:       libcurl
Provides:       %{name}-service = %{version}-%{release}
Conflicts:      %{name}-podman
Conflicts:      %{name}-docker
%{?systemd_requires}

%global common_description \
ovirt-autoscaling keeps groups of oVirt VMs at the size their scaling policies\
ask for, like AWS Auto Scaling groups: VMs are created from a template and\
removed again, by metrics (Prometheus or oVirt DWH) or on request. The REST API\
(/ovirt-autoscaling-api/ on the engine) takes SSO tokens of the engine.

%description
%{common_description}

This package runs the service from a Python virtual environment in
%{venv}.

%package common
Summary:        Configuration and setup of ovirt-autoscaling
BuildArch:      noarch
Requires:       %{name}-service = %{version}-%{release}
Requires:       python3
Requires:       httpd
Requires:       mod_ssl
Requires(pre):  shadow-utils
Requires(post): policycoreutils-python-utils
Requires(postun): policycoreutils-python-utils
Recommends:     ovirt-engine

%description common
%{common_description}

This package holds what every way to run the service shares: the configuration
in /etc/ovirt-autoscaling, ovirt-autoscaling-setup, the unit
ovirt-autoscaling-prepare that derives the engine URL and CA at every start, the
Apache configuration of /ovirt-autoscaling-api/ and the service user. The
service itself comes from ovirt-autoscaling (venv), ovirt-autoscaling-podman or
ovirt-autoscaling-docker.

%package -n %{hvpkg}
Summary:        Metadata of ovirt-autoscaling instances for ovirt-ovn-metadata-agent
BuildArch:      noarch
# vendor data targets in drop-in files (phase 4.1); EC2 meta-data providers (phase 4.2)
# are used when the agent has them
Requires:       ovirt-ovn-metadata-agent
Requires:       python3
%{?systemd_requires}

%description -n %{hvpkg}
%{common_description}

This package goes on the hypervisors that run ovirt-ovn-metadata-agent. It gives
the VMs of auto scaling groups their lifecycle state, the termination notice,
the rebalance recommendation and their tags in vendor_data2.json["autoscaling"]
and at the EC2 meta-data paths of AWS Auto Scaling, and installs the lifecycle
helper in them with cloud-init. It asks the ovirt-autoscaling API with the
engine account of the agent.

%prep
%setup -q
mkdir wheels
tar -xf %{SOURCE1} -C wheels

%build

%install
# the venv, without pip, installed from the wheels only
python3.12 -m venv --without-pip %{buildroot}%{venv}
python3.12 -m pip --python %{buildroot}%{venv}/bin/python install -q --no-index --no-cache-dir \
    --no-compile --disable-pip-version-check wheels/*.whl
# scripts and pyvenv.cfg name the venv by its installed path
grep -lrIF '%{buildroot}' %{buildroot}%{venv} | xargs -r sed -i 's|%{buildroot}||g'
python3.12 -m compileall -q -j0 -s %{buildroot} -p / %{buildroot}%{venv}/lib
install -D -m 0644 packaging/systemd/%{service}.service %{buildroot}%{_unitdir}/%{service}.service

# common
install -d -m 0750 %{buildroot}%{_sysconfdir}/%{service}/conf.d
install -m 0640 packaging/%{service}.conf %{buildroot}%{_sysconfdir}/%{service}/%{service}.conf
install -m 0644 packaging/container.env %{buildroot}%{_sysconfdir}/%{service}/container.env
install -D -m 0644 packaging/httpd/z-ovirt-autoscaling-api.conf \
    %{buildroot}%{_sysconfdir}/httpd/conf.d/z-ovirt-autoscaling-api.conf
install -D -m 0644 packaging/systemd/%{service}-prepare.service %{buildroot}%{_unitdir}/%{service}-prepare.service
install -D -m 0755 packaging/libexec/prepare %{buildroot}%{_libexecdir}/%{service}/prepare
install -D -m 0755 packaging/libexec/engine %{buildroot}%{_libexecdir}/%{service}/engine
sed 's|@IMAGE@|%{as_image}|' packaging/ovirt-autoscaling-setup > ovirt-autoscaling-setup
install -D -m 0755 ovirt-autoscaling-setup %{buildroot}%{_bindir}/ovirt-autoscaling-setup
install -d -m 0750 %{buildroot}%{_sharedstatedir}/%{service}

# hypervisors
install -D -m 0755 hypervisor/target.py %{buildroot}%{_libexecdir}/%{hvpkg}/target
install -D -m 0644 hypervisor/systemd/%{hvpkg}.socket %{buildroot}%{_unitdir}/%{hvpkg}.socket
install -D -m 0644 hypervisor/systemd/%{hvpkg}.service %{buildroot}%{_unitdir}/%{hvpkg}.service
install -D -m 0644 hypervisor/vendor-targets.d/autoscaling.conf \
    %{buildroot}%{agent_lib}/vendor-targets.d/autoscaling.conf
install -D -m 0644 hypervisor/ec2-meta.d/autoscaling.conf %{buildroot}%{agent_lib}/ec2-meta.d/autoscaling.conf
install -D -m 0640 hypervisor/target.conf %{buildroot}%{_sysconfdir}/%{hvpkg}/target.conf

%pre common
getent group %{service} >/dev/null || groupadd -r %{service}
getent passwd %{service} >/dev/null || \
    useradd -r -g %{service} -d %{_sharedstatedir}/%{service} -s /sbin/nologin -c "oVirt Autoscaling" %{service}
:

%post common
# the engine's Apache may connect to the API port
semanage port -a -t http_port_t -p tcp %{api_port} 2>/dev/null || \
    semanage port -m -t http_port_t -p tcp %{api_port} 2>/dev/null || :
systemctl daemon-reload >/dev/null 2>&1 || :
systemctl try-reload-or-restart httpd.service >/dev/null 2>&1 || :
if [ $1 -eq 1 ]; then
    echo "ovirt-autoscaling: on the engine host run, as root:"
    echo "  ovirt-autoscaling-setup db setup --engine     # or --url for a database of its own"
    echo "  ovirt-autoscaling-setup sso"
    echo "  ovirt-autoscaling-setup metrics --dwh         # or --prometheus URL"
    echo "set [OVIRT] username and password in /etc/ovirt-autoscaling/conf.d, then"
    echo "  systemctl restart ovirt-autoscaling"
fi

%postun common
systemctl daemon-reload >/dev/null 2>&1 || :
if [ $1 -eq 0 ]; then
    semanage port -d -t http_port_t -p tcp %{api_port} 2>/dev/null || :
    systemctl try-reload-or-restart httpd.service >/dev/null 2>&1 || :
fi

# The unit is enabled at installation and runs once ovirt-autoscaling-setup has run. A
# `dnf swap` to -podman or -docker stops it here and %%posttrans of the new package starts
# it again.
%post
systemctl daemon-reload >/dev/null 2>&1 || :
# enabled in %%posttrans, when the unit of a package swapped out is gone
if [ $1 -eq 1 ]; then
    mkdir -p /run/%{service} && touch /run/%{service}/.enable
fi

%preun
if [ $1 -eq 0 ]; then
    if systemctl is-active -q %{service}.service; then
        mkdir -p /run/%{service} && touch /run/%{service}/.start-after-swap
    fi
    systemctl stop %{service}.service >/dev/null 2>&1 || :
fi

%postun
systemctl daemon-reload >/dev/null 2>&1 || :
if [ $1 -eq 0 ] && [ ! -e %{_unitdir}/%{service}.service ]; then
    rm -f %{_sysconfdir}/systemd/system/multi-user.target.wants/%{service}.service
fi

%posttrans
systemctl daemon-reload >/dev/null 2>&1 || :
if [ -e /run/%{service}/.enable ]; then
    rm -f /run/%{service}/.enable
    systemctl enable %{service}.service >/dev/null 2>&1 || :
fi
if [ -e /run/%{service}/.start-after-swap ]; then
    rm -f /run/%{service}/.start-after-swap
    systemctl start %{service}.service >/dev/null 2>&1 || :
else
    systemctl try-restart %{service}.service >/dev/null 2>&1 || :
fi

# The sockets listen from installation on; the service starts on the agent's first request.
%post -n %{hvpkg}
systemctl daemon-reload >/dev/null 2>&1 || :
if [ $1 -eq 1 ]; then
    systemctl enable --now %{hvpkg}.socket >/dev/null 2>&1 || :
fi

%preun -n %{hvpkg}
%systemd_preun %{hvpkg}.service %{hvpkg}.socket

%postun -n %{hvpkg}
%systemd_postun_with_restart %{hvpkg}.service

%files
%license LICENSE
%{venv}
%{_unitdir}/%{service}.service

%files common
%license LICENSE
%doc README.md AUTHORS docs/monitoring.md docs/monitoring
%dir %attr(0750,root,%{service}) %{_sysconfdir}/%{service}
%dir %attr(0750,root,%{service}) %{_sysconfdir}/%{service}/conf.d
%config(noreplace) %attr(0640,root,%{service}) %{_sysconfdir}/%{service}/%{service}.conf
%config(noreplace) %{_sysconfdir}/%{service}/container.env
%config(noreplace) %{_sysconfdir}/httpd/conf.d/z-ovirt-autoscaling-api.conf
%{_unitdir}/%{service}-prepare.service
%dir %{_libexecdir}/%{service}
%{_libexecdir}/%{service}/prepare
%{_libexecdir}/%{service}/engine
%{_bindir}/ovirt-autoscaling-setup
%dir %attr(0750,%{service},%{service}) %{_sharedstatedir}/%{service}

%files -n %{hvpkg}
%license LICENSE
%dir %{_libexecdir}/%{hvpkg}
%{_libexecdir}/%{hvpkg}/target
%{_unitdir}/%{hvpkg}.socket
%{_unitdir}/%{hvpkg}.service
%{agent_lib}/vendor-targets.d/autoscaling.conf
# agents before phase 4.2 have no ec2-meta.d
%dir %{agent_lib}/ec2-meta.d
%{agent_lib}/ec2-meta.d/autoscaling.conf
%dir %attr(0750,root,root) %{_sysconfdir}/%{hvpkg}
%config(noreplace) %attr(0640,root,root) %{_sysconfdir}/%{hvpkg}/target.conf

%changelog
* Fri Jan 01 2027 Ride7Thus <dred924@gmail.com> - 2.3.1-1
- 2.3.1: with SQLite, a cancelled launch no longer leaves the database locked

* Fri Jan 01 2027 Ride7Thus <dred924@gmail.com> - 2.3.0-1
- 2.3.0: affinity of a group: an affinity group the service keeps (its VMs on
  different hosts or on one, soft or hard), or existing ones of the cluster
- A VM no host is suitable for (a hard affinity rule, full hosts, no host up) is
  no longer deleted and made again: it waits for a host (placement_reason of
  the instance)
- suspend-processes and resume-processes of a group: its unhealthy instances
  are not replaced, or not checked, while that is suspended

* Fri Jan 01 2027 Ride7Thus <dred924@gmail.com> - 2.2.0-1
- 2.2.0: GET /v2/activities, the scaling activities of all groups
- The disks of a deleted VM that the engine left, marked illegal (their storage
  domain was not active), are deleted too; the instance stays until they are

* Thu Dec 31 2026 Ride7Thus <dred924@gmail.com> - 2.1.3-1
- 2.1.3: created_at and updated_at of the API are in UTC with a time zone, as
  the contract says, also when the PostgreSQL server is not in UTC; a VM that
  is slow to start is no longer logged as an error
- /metrics: failures by operation, launch duration, the age of the oldest
  launch, sizes and limit of the groups, unhealthy and standby instances,
  values of the scaling policies, instance refreshes, notifications, requests
  to the engine, the provider and the metrics source; [API] metrics-token;
  docs/monitoring.md with alert rules
- A VM that disappears after its launching hooks sends LAUNCH_ERROR, like any
  other failed launch
- A group that shrinks gives up instances still launching before instances in
  service; an instance refresh no longer waits for launches of an older version;
  no VM is created from a version the group has just left
- A launch goes on after a restart of the engine instead of failing; the
  deletion of an instance ends its launch
- A VM whose status is unknown (the engine lost its host) is replaced after
  [CONTROLLER] unknown-vm-timeout, 10 minutes by default, instead of on the
  second health check
- SQLite: a group whose desired capacity was adjusted no longer waits 30 s for
  its own transaction ("database is locked")

* Tue Dec 29 2026 Ride7Thus <dred924@gmail.com> - 2.1.2-1
- 2.1.2: oVirt events: the deletion event names the disks that were detached
  and kept; a VM that cannot be deleted gets a warning with the engine error
  in its events (throttled), and a VM left over by a failed launch an error;
  the events of a new VM, of an unhealthy one and of a drain are linked to the
  VM; a new VM is announced also when it is in service after its launching
  hooks; set-health has its event
- README: the libvirt exporter that the prometheus source needs, how the ram
  metric differs between the sources

* Mon Dec 28 2026 Ride7Thus <dred924@gmail.com> - 2.1.1-1
- 2.1.1: a deleted VM takes only the disks it was created with; disks
  attached later (by hand, by a CSI driver) are detached first and stay in
  oVirt, they are named in the terminate activity; a VM whose disk cannot be
  detached is not deleted (retried). Instances record their disks (migration
  2f8b6d4e1a73); a VM of an earlier version keeps every disk that is not
  surely a clone of its template disks

* Sun Dec 27 2026 Ride7Thus <dred924@gmail.com> - 2.1.0-1
- 2.1.0: the service no longer calls Kubernetes: kubernetes_node, the
  cpu_requests / ram_requests policies and [KUBERNETES] are gone (the
  migration deletes such policies); a client drains its nodes in lifecycle
  hooks and sets the capacity itself
- POST /v2/instances/{vm_id}/record-lifecycle-action-heartbeat;
  EC2_INSTANCE_TERMINATE also for a VM gone from oVirt
- Group names are unique (409); the migration renames groups that share one
- Secrets of notification targets in the database are encrypted with the key
  in /etc/ovirt-autoscaling/secret.key
- ovirt-autoscaling-setup engine-user: an engine user of the service's own,
  ovirt-autoscaling@internal with the role AutoscalingService; [OVIRT]
  password-file; GET /v2/info names the engine user
- Networks of groups (network_interfaces): a vNIC profile asg-<group>-<nic> of
  the service per NIC with the security groups of ovirt-provider-ovn; changed
  security groups apply to the running VMs at once, VMs on a former network
  are replaced by an instance refresh; GET /v2/groups/{id}/vnic-profiles

* Sun Dec 27 2026 Ride7Thus <dred924@gmail.com> - 2.0.0-1
- 2.0.0: API v2 with the SSO of the engine; SQLite, MariaDB and PostgreSQL
  (a schema in the engine database); metrics from Prometheus or ovirt-dwh;
  launch templates, lifecycle hooks and notifications, termination notice,
  load balancers of ovirt-provider-ovn, instance refresh, instance metadata
- Packages: the service from a venv, -podman, -docker and -image; -common with
  the configuration, ovirt-autoscaling-setup, the prepare unit and Apache
- ovirt-ovn-metadata-agent-autoscaling: the metadata of instances for
  ovirt-ovn-metadata-agent on the hypervisors
