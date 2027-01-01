# Offline installation: the service image as an RPM. Loads the image into the storage of the
# engine that runs ovirt-autoscaling (podman or docker, as the installed -podman or -docker
# package says) under the name the units use, so the engine host needs no registry access.
# Podman resolves the short name to localhost/..., docker gets a tag with the short name.
#
#   rpmbuild -bb --define 'as_version 2.0.0' --define 'image_version 2.0.0.dev0' ...

%{!?as_version: %global as_version 0.0.0}
%{!?as_release: %global as_release 1}
# the version in the image name (the Python version, e.g. 2.0.0.dev0)
%{!?image_version: %global image_version %{as_version}}
%global service ovirt-autoscaling
%global local_image localhost/ovirt-autoscaling:%{image_version}
%global unit_image ovirt-autoscaling:%{image_version}
# the tarball is a container image, nothing to strip or inspect
%global debug_package %{nil}
%global __os_install_post %{nil}

Name:           ovirt-autoscaling-image
Version:        %{as_version}
Release:        %{as_release}%{?dist}
Summary:        Image of ovirt-autoscaling, for engine hosts without registry access
License:        GPLv2
URL:            https://github.com/Ride7Thus/ovirt-autoscaling
Source0:        ovirt-autoscaling-image.tar
Source1:        LICENSE
ExclusiveArch:  x86_64 aarch64

Requires:       (%{service}-podman = %{version} or %{service}-docker = %{version})

%description
The container image of ovirt-autoscaling (%{unit_image}). Installing it loads
the image into podman or docker, whichever runs the %{service} unit, and
restarts the unit with it.

%prep
cp %{SOURCE1} .

%build

%install
install -D -m 0644 %{SOURCE0} %{buildroot}%{_datadir}/%{service}/image.tar

%post
if [ "$(%{_libexecdir}/%{service}/engine 2>/dev/null)" = docker ]; then
    docker load -q -i %{_datadir}/%{service}/image.tar >/dev/null && \
        docker tag %{local_image} %{unit_image} || :
else
    podman load -q -i %{_datadir}/%{service}/image.tar >/dev/null || :
fi
systemctl daemon-reload >/dev/null 2>&1 || :
systemctl try-restart %{service}.service >/dev/null 2>&1 || :

%postun
if [ $1 -eq 0 ]; then
    if command -v podman >/dev/null 2>&1; then podman rmi %{local_image} >/dev/null 2>&1 || :; fi
    if command -v docker >/dev/null 2>&1; then docker rmi %{unit_image} %{local_image} >/dev/null 2>&1 || :; fi
fi

%files
%license LICENSE
%{_datadir}/%{service}/image.tar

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
- Image of ovirt-autoscaling for offline installation
