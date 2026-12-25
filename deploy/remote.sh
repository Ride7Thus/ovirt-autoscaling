#!/bin/sh
# Runs as root on <location>-ovirt-tools, started by deploy/deploy.sh once it has unpacked the
# release (git archive, generated .env, <LOCATION>.cer, REVISION) to <dir>.new:
#
#   remote.sh <dir> <image>        image: ovirt-autoscaling:<commit sha>, AUTOSCALER_IMAGE in .env
#
# Stops if the host runs another deployment of the autoscaler. Otherwise builds the image from
# <dir>.new, puts <dir>.new in place of <dir> (the previous directory stays as <dir>.prev),
# applies the migrations and recreates the autoscaler container, waiting until the containers
# are healthy.
set -eu

dir=$1
image=$2
new=$dir.new
project=ovirt-autoscaling
volume=${project}_pgdata

# A deployment set up by hand in another directory or compose project would keep running next
# to this stack, which would start on an empty database. Stop before building or moving
# anything when a running container belongs to this project but another directory, or to
# another project and has OS_AUTH_URL; or when the volume does not exist yet, but a Postgres
# container of another project runs or another pgdata volume exists.
docker volume inspect "$volume" >/dev/null 2>&1 && no_volume= || no_volume="there is no volume $volume"
other_deployment() {
    docker ps --format '{{.Names}} {{.Image}} {{.Label "com.docker.compose.project"}} {{.Label "com.docker.compose.project.working_dir"}}' |
        while read -r name ctr_image ctr_project workdir; do
            if [ "$ctr_project" = "$project" ]; then
                [ "$workdir" = "$dir" ] || echo "  container $name: compose project $project started in $workdir"
            elif docker container inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$name" | grep -q '^OS_AUTH_URL='; then
                echo "  container $name: an autoscaler, compose project ${ctr_project:-none}"
            elif [ -n "$no_volume" ]; then
                case $ctr_image in *postgres*) echo "  container $name: $ctr_image, compose project ${ctr_project:-none}" ;; esac
            fi
        done
    [ -z "$no_volume" ] || docker volume ls -q | sed -n '/pgdata/s/^/  volume /p'
}
found=$(other_deployment)
if [ -n "$found" ]; then
    {
        echo "This host may run another deployment of the autoscaler${no_volume:+ ($no_volume)}:"
        echo "$found"
        echo "Nothing was built or moved. Move that deployment to $dir (compose project $project, data in the volume $volume) or remove it, then deploy again."
        [ -z "$no_volume" ] || echo "If the Postgres or volumes above are not the autoscaler's, create the empty volume $volume instead."
    } >&2
    exit 1
fi

# docker-compose.override.yaml is host-local and not in git: keep it
if [ -f "$dir/docker-compose.override.yaml" ]; then
    cp -p "$dir/docker-compose.override.yaml" "$new/"
fi
chown -R root:root "$new"
chmod 755 "$new"

# Build before touching anything: if it fails, the live directory and the stack stay as they are
cd "$new"
docker compose build

cd /
rm -rf "$dir.prev"
if [ -d "$dir" ]; then
    mv "$dir" "$dir.prev"
fi
mv "$new" "$dir"
cd "$dir"

# alembic upgrade head; a database with a revision generated on the host is stamped from its schema first
docker compose run --rm -T autoscaler python3 -m db.migrate
# Always a new autoscaler container; Postgres is recreated only when its configuration changes
docker compose up -d --no-build --force-recreate --wait --wait-timeout 300 autoscaler
docker compose ps

# Keep only the deployed image: older commits, and the untagged name of the builds before
# AUTOSCALER_IMAGE
docker images --format '{{.Repository}}:{{.Tag}}' "${image%:*}" | grep -vxF "$image" | xargs -r docker rmi || true
docker rmi ovirt-autoscaling-autoscaler:latest 2>/dev/null || true
docker image prune -f
echo "Deployed $(cat REVISION) as $image, the previous directory is $dir.prev"
