#!/bin/sh
# Builds the RPMs in an EL9 container (the host needs only podman or docker).
#   packaging/build-rpm.sh rpm|srpm <version> <image> [<platform>]
# <version> is the Python version (2.0.0; 2.0.0.dev0 gives RPM version 2.0.0, release
# 0.1.dev0); <platform> (linux/amd64) builds the venv package for another architecture.
# The -image RPM is built as well when dist/ovirt-autoscaling-image.tar exists (make image-tar).
# In CI the job runs packaging/rpmbuild.sh in the EL9 image itself.
set -eu
target=${1:-rpm}
version=${2:?version}
image=${3:?image}
platform=${4:-}
engine=$(command -v podman || command -v docker)
root=$(cd "$(dirname "$0")/.." && pwd)

exec "$engine" run --rm ${platform:+--platform "$platform"} -v "$root:/work:z" -w /work \
    quay.io/centos/centos:stream9 packaging/rpmbuild.sh "$target" "$version" "$image"
