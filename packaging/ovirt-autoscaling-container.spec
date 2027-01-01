# ovirt-autoscaling run as a container on the engine host, one package per container engine:
#   ovirt-autoscaling-podman  quadlet unit (podman >= 4.4)
#   ovirt-autoscaling-docker  systemd unit running docker
# Both conflict with each other and with ovirt-autoscaling (venv), provide
# ovirt-autoscaling-service and need ovirt-autoscaling-common (ovirt-autoscaling.spec); the
# unit is named ovirt-autoscaling in all three. The image: built (make image), loaded
# (ovirt-autoscaling-image) or pulled and tagged with the name of the unit; it is never pulled
# by the unit.
#
#   rpmbuild -ba --define 'as_version 2.0.0' [--define 'as_release 1'] [--define 'as_image ...'] ...

%{!?as_version: %global as_version 0.0.0}
%{!?as_release: %global as_release 1}
%{!?as_image: %global as_image ovirt-autoscaling:%{as_version}}
%global service ovirt-autoscaling

Name:           ovirt-autoscaling-container
Version:        %{as_version}
Release:        %{as_release}%{?dist}
Summary:        ovirt-autoscaling run as a container
License:        GPLv2
URL:            https://github.com/Ride7Thus/ovirt-autoscaling
Source0:        %{service}-%{version}.tar.gz
BuildArch:      noarch

BuildRequires:  systemd-rpm-macros

%global common_requires \
Requires:       %{service}-common = %{version}-%{release} \
Provides:       %{service}-service = %{version}-%{release}

%global common_description \
ovirt-autoscaling keeps groups of oVirt VMs at the size their scaling policies\
ask for, like AWS Auto Scaling groups. This package runs the service image\
(%{as_image}) on the engine host with the host network and the configuration\
of ovirt-autoscaling-common; ovirt-autoscaling-setup runs in the same image.

%description
%{common_description}

%package -n %{service}-podman
Summary:        ovirt-autoscaling run with podman
%{common_requires}
Requires:       podman >= 4.4
Conflicts:      %{service}
Conflicts:      %{service}-docker

%description -n %{service}-podman
%{common_description}
The container runs with podman: a quadlet unit in /etc/containers/systemd.

%package -n %{service}-docker
Summary:        ovirt-autoscaling run with docker
%{common_requires}
Requires:       /usr/bin/docker
Conflicts:      %{service}
Conflicts:      %{service}-podman

%description -n %{service}-docker
%{common_description}
The container runs with docker: a systemd unit running docker run.

%prep
%setup -q -n %{service}-%{version}

%build

%install
sed 's|@IMAGE@|%{as_image}|' packaging/systemd/%{service}.container > %{service}.container
install -D -m 0644 %{service}.container %{buildroot}%{_sysconfdir}/containers/systemd/%{service}.container
install -d %{buildroot}%{_sysconfdir}/containers/systemd/%{service}.container.d

sed 's|@IMAGE@|%{as_image}|' packaging/systemd/%{service}-docker.service > %{service}.service
install -D -m 0644 %{service}.service %{buildroot}%{_unitdir}/%{service}.service

# The quadlet unit is enabled by its [Install] section, the docker unit at installation; both
# run once ovirt-autoscaling-setup has run. A `dnf swap` between the three packages stops the
# service in %%preun of the old one and %%posttrans of the new one starts it again.
%global common_preun \
if [ $1 -eq 0 ]; then \
    if systemctl is-active -q %{service}.service; then \
        mkdir -p /run/%{service} && touch /run/%{service}/.start-after-swap \
    fi \
    systemctl stop %{service}.service >/dev/null 2>&1 || : \
fi

%global common_posttrans \
systemctl daemon-reload >/dev/null 2>&1 || : \
if [ -e /run/%{service}/.enable ]; then \
    rm -f /run/%{service}/.enable \
    systemctl enable %{service}.service >/dev/null 2>&1 || : \
fi \
if [ -e /run/%{service}/.start-after-swap ]; then \
    rm -f /run/%{service}/.start-after-swap \
    systemctl start %{service}.service >/dev/null 2>&1 || : \
else \
    systemctl try-restart %{service}.service >/dev/null 2>&1 || : \
fi

%post -n %{service}-podman
systemctl daemon-reload >/dev/null 2>&1 || :

%post -n %{service}-docker
systemctl daemon-reload >/dev/null 2>&1 || :
# enabled in %%posttrans, when the unit of a package swapped out is gone
if [ $1 -eq 1 ]; then
    mkdir -p /run/%{service} && touch /run/%{service}/.enable
fi

%preun -n %{service}-podman
%{common_preun}

%preun -n %{service}-docker
%{common_preun}

%postun -n %{service}-podman
systemctl daemon-reload >/dev/null 2>&1 || :

%postun -n %{service}-docker
systemctl daemon-reload >/dev/null 2>&1 || :
if [ $1 -eq 0 ] && [ ! -e %{_unitdir}/%{service}.service ]; then
    rm -f %{_sysconfdir}/systemd/system/multi-user.target.wants/%{service}.service
fi

%posttrans -n %{service}-podman
%{common_posttrans}

%posttrans -n %{service}-docker
%{common_posttrans}

%files -n %{service}-podman
%license LICENSE
%{_sysconfdir}/containers/systemd/%{service}.container
%dir %{_sysconfdir}/containers/systemd/%{service}.container.d

%files -n %{service}-docker
%license LICENSE
%{_unitdir}/%{service}.service

%changelog
* Fri Jan 01 2027 Ride7Thus <dred924@gmail.com> - 2.3.1-1
- 2.3.1

* Fri Jan 01 2027 Ride7Thus <dred924@gmail.com> - 2.3.0-1
- 2.3.0

* Fri Jan 01 2027 Ride7Thus <dred924@gmail.com> - 2.2.0-1
- 2.2.0

* Thu Dec 31 2026 Ride7Thus <dred924@gmail.com> - 2.1.3-1
- 2.1.3

* Tue Dec 29 2026 Ride7Thus <dred924@gmail.com> - 2.1.2-1
- 2.1.2

* Mon Dec 28 2026 Ride7Thus <dred924@gmail.com> - 2.1.1-1
- 2.1.1

* Sun Dec 27 2026 Ride7Thus <dred924@gmail.com> - 2.1.0-1
- 2.1.0

* Sun Dec 27 2026 Ride7Thus <dred924@gmail.com> - 2.0.0-1
- ovirt-autoscaling-podman (quadlet) and ovirt-autoscaling-docker
