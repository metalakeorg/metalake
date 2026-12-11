#!/bin/bash
# Q5's service host: Polaris 1.9.1 on relational-jdbc in the catalog's PostgreSQL, its counters sidecar beside it, the
# realm and the catalog bootstrapped. Launched through SSM by aws-run.sh before the engine host's session; it ends
# once Polaris answers, leaving Polaris running, and leaves the root principal's credential as a SecureString
# parameter for the engine host.
#
#   service-session.sh <session> <commit> <data bucket> <results bucket> <catalog host> <catalog secret ARN> <parameter>
#
# Its record lands in s3://<results bucket>/q5/<session>/service/: this script's output, the images' digests, the
# host's facts. aws-run.sh fetches Polaris's own log there before the testbed goes.
set -euo pipefail
session=$1 commit=$2 data=$3 results=$4 catalog_host=$5 secret_arn=$6 parameter=$7
region=${AWS_REGION:-us-east-1}
repo=/mnt/nvme/bootstrap
work=/mnt/nvme/q5
here="$work/service"
dest="s3://${results}/q5/${session}/service"
mountpoint -q /mnt/nvme || { echo "/mnt/nvme is not mounted: refusing to start"; exit 1; }
mkdir -p "$here"
exec > >(tee -a "$here/session.log") 2>&1
log() { echo "[$(date -u +%H:%M:%S)] $*"; }
sync_up() { aws s3 sync --region "$region" --only-show-errors "$here" "$dest" || true; }
trap sync_up EXIT

log "service host, session ${session}, commit ${commit}"
{ uname -a; nproc; free -g; } > "$here/facts.txt" 2>&1 || true

for image in apache/polaris:1.9.1 apache/polaris-admin-tool:1.9.1 postgres:17 curlimages/curl:8.24.0; do
  docker pull -q "$image" > /dev/null
  docker image inspect --format '{{index .RepoDigests 0}}' "$image" >> "$here/images.txt"
done
docker build -q -t q5-counters "$repo/eval/q5/polaris/server/counters" > /dev/null

# The catalog's master password for this shell only; Polaris's role and the root principal's secret made here.
PGPASSWORD=$(aws secretsmanager get-secret-value --region "$region" --secret-id "$secret_arn" \
  --query SecretString --output text | python3 -c 'import json, sys; print(json.load(sys.stdin)["password"])')
export PGPASSWORD
polaris_password=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
client_id=q5root
client_secret=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
psql() {
  docker run --rm --network host -e PGPASSWORD postgres:17 \
    psql "host=${catalog_host} dbname=lake user=metalake sslmode=require" -v ON_ERROR_STOP=1 -qAt "$@"
}
log "Polaris's role and database"
psql -c "drop database if exists polaris" -c "drop role if exists polaris"
psql -c "create role polaris login password '${polaris_password}'"
psql -c "grant polaris to metalake" -c "create database polaris owner polaris"

docker network create q5 > /dev/null 2>&1 || true
export Q5_NET=q5 Q5_REALM=POLARIS Q5_CATALOG=q5 Q5_BUCKET=$data Q5_PREFIX=q5/polaris AWS_REGION=$region
export Q5_PG_ADMIN_URL="postgresql://metalake@${catalog_host}:5432/polaris?sslmode=require"
export QUARKUS_DATASOURCE_JDBC_URL="jdbc:postgresql://${catalog_host}:5432/polaris?sslmode=require"
export QUARKUS_DATASOURCE_USERNAME=polaris QUARKUS_DATASOURCE_PASSWORD=$polaris_password
export Q5_CLIENT_ID=$client_id Q5_CLIENT_SECRET=$client_secret
export Q5_POLARIS_URI=http://q5-polaris:8181 Q5_POLARIS_HEALTH=http://q5-polaris:8182/q/health/ready
bootstrap="$repo/eval/q5/polaris/server/bootstrap.sh"

log "realm"
bash "$bootstrap" db
log "Polaris"
docker rm -f q5-polaris q5-counters > /dev/null 2>&1 || true
# Its own bridge namespace, ports published: the sidecar's counters hold Polaris's traffic alone, not the host's.
docker run -d --name q5-polaris --network q5 -p 8181:8181 -p 8182:8182 -p 9100:9100 \
  --env-file "$repo/eval/q5/polaris/server/polaris.env" \
  -e QUARKUS_DATASOURCE_JDBC_URL -e QUARKUS_DATASOURCE_USERNAME -e QUARKUS_DATASOURCE_PASSWORD -e AWS_REGION \
  apache/polaris:1.9.1 > /dev/null
docker run -d --name q5-counters --network container:q5-polaris --cap-add NET_ADMIN \
  -e Q5_PG_PORT=5432 -e Q5_S3_PORT=443 q5-counters > /dev/null
log "catalog"
bash "$bootstrap" catalog
docker inspect --format '{{.Image}}' q5-polaris > "$here/polaris.image-id"

# The credential for the engine host, as a SecureString it alone may read; aws-run.sh deletes it at the end.
aws ssm put-parameter --region "$region" --name "$parameter" --type SecureString --overwrite \
  --value "${client_id}:${client_secret}" > /dev/null
log "Polaris is up; credential in ${parameter}"
