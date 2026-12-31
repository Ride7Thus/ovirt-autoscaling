#!/bin/sh
# Builds the RPMs on EL9 (in the container of build-rpm.sh or of the CI job), from the
# root of the repository, into dist/rpmbuild.
#   packaging/rpmbuild.sh rpm|srpm <version> <image>
set -eu
target=${1:-rpm}
python_version=${2:?version}
image=${3:?image}
name=ovirt-autoscaling
top=$(pwd)/dist/rpmbuild

case $python_version in
    *.dev*) version=${python_version%%.dev*}; release=0.1.dev${python_version##*.dev} ;;
    *) version=$python_version; release=1 ;;
esac

dnf -q -y install rpm-build systemd-rpm-macros tar gzip python3.12 python3.12-pip >/dev/null
mkdir -p "$top/SOURCES"
tar -czf "$top/SOURCES/$name-$version.tar.gz" --transform "s,^,$name-$version/," \
    ovirt_autoscaling hypervisor packaging docs/monitoring.md docs/monitoring pyproject.toml requirements.txt README.md LICENSE AUTHORS

rb() {
    rpmbuild --define "_topdir $top" --define "as_version $version" --define "as_release $release" \
        --define "as_image $image" "$@"
}

if [ "$target" = srpm ]; then
    rb -bs packaging/$name-container.spec
    # the srpm of the venv package needs its wheels: make rpm builds them
    echo "skipped $name.spec: make rpm" >&2
else
    # the wheels of the venv package, built for this architecture
    dnf -q -y install python3.12-devel gcc libxml2-devel libcurl-devel openssl-devel >/dev/null
    src=$(mktemp -d)
    wheels=$(mktemp -d)
    tar -xzf "$top/SOURCES/$name-$version.tar.gz" -C "$src"
    python3.12 -m pip wheel -q --no-cache-dir --disable-pip-version-check --wheel-dir "$wheels" \
        -r "$src/$name-$version/requirements.txt" "$src/$name-$version"
    tar -cf "$top/SOURCES/$name-wheels-$version.tar" -C "$wheels" .
    rm -rf "$src" "$wheels"

    rb -ba packaging/$name-container.spec
    rb -ba packaging/$name.spec
    if [ -f dist/$name-image.tar ]; then
        cp dist/$name-image.tar LICENSE "$top/SOURCES/"
        rb -bb --define "image_version $python_version" packaging/$name-image.spec
    fi
fi
find "$top/RPMS" "$top/SRPMS" -name "*.rpm" 2>/dev/null | sed "s,^$(pwd)/,,"
