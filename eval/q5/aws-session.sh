#!/bin/bash
set -euo pipefail
session=$1 commit=$2 digest=$3 data=$4 results=$5 catalog_host=$6 secret_arn=$7 service=$8 parameter=$9
measured=${10:-}
measured_arg=()
[[ -z "$measured" ]] || measured_arg=(--measured "$measured")
region=${AWS_REGION:-us-east-1}
work=/mnt/nvme/q5
here="$work/sessions/$session"
dest="s3://${results}/q5/${session}"
mountpoint -q /mnt/nvme || { echo "/mnt/nvme is not mounted: refusing to start"; exit 1; }
mkdir -p "$here"/{image,results,commits,host}

exec > >(tee -a "$here/session.log") 2>&1
log() { echo "[$(date -u +%H:%M:%S)] $*"; }

sync_up() { aws s3 sync --region "$region" --only-show-errors "$here" "$dest" --exclude "service/*" || true; }
(while sleep 60; do sync_up; done) &
syncer=$!
finish() {
  status=$?
  log "session exits with status ${status}"
  cp /var/log/cloud-init-output.log "$here/host/" 2>/dev/null || true
  kill "$syncer" 2>/dev/null || true
  sync_up
}
trap finish EXIT

log "session ${session}, commit ${commit}, measured commits ${measured:-as designed}"
{ uname -a; nproc; free -g; df -h /mnt/nvme; lsblk; } > "$here/host/facts.txt" 2>&1 || true

log "harness image, archive sha256 ${digest}"
aws s3 cp --region "$region" --only-show-errors "${dest}/image/q5-harness.tar.gz" "$work/q5-harness.tar.gz"
archive=$(sha256sum "$work/q5-harness.tar.gz" | cut -d' ' -f1)
echo "$archive" > "$here/image/q5-harness.tar.gz.loaded-sha256"
[[ "$archive" == "$digest" ]] || { log "the archive downloaded is ${archive}, not ${digest}"; exit 1; }
gunzip -c "$work/q5-harness.tar.gz" | docker load > "$here/image/load.log"
docker image inspect --format '{{.Id}}' q5-harness > "$here/image/q5-harness.loaded-id"
docker pull -q postgres:17 > /dev/null
docker image inspect --format '{{index .RepoDigests 0}}' postgres:17 > "$here/image/postgres.digest"
sync_up

PGPASSWORD=$(aws secretsmanager get-secret-value --region "$region" --secret-id "$secret_arn" \
  --query SecretString --output text | python3 -c 'import json, sys; print(json.load(sys.stdin)["password"])')
Q5_POLARIS_CREDENTIAL=$(aws ssm get-parameter --region "$region" --name "$parameter" --with-decryption \
  --query Parameter.Value --output text)
Q5_PROBE_PASSWORD=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
export PGPASSWORD Q5_POLARIS_CREDENTIAL Q5_PROBE_PASSWORD
catalog="postgresql://metalake@${catalog_host}:5432/lake?sslmode=require"

harness() {
  docker run --rm --network host -e PGPASSWORD -e Q5_POLARIS_CREDENTIAL -e Q5_PROBE_PASSWORD -e AWS_REGION="$region" \
    -v "$work:/work" -v /var/run/docker.sock:/var/run/docker.sock -w /q5 q5-harness "$@"
}
psql() {
  docker run --rm --network host -e PGPASSWORD postgres:17 \
    psql "host=${catalog_host} dbname=lake user=metalake sslmode=require" -v ON_ERROR_STOP=1 -qAt "$@"
}

log "catalog"
psql -c "select version()" -c "show track_commit_timestamp" -c "show pg_stat_statements.track" -c "show jit" \
  -c "show max_connections" -c "show synchronous_commit" | tee "$here/host/postgres.txt"
psql -c "create extension if not exists pg_stat_statements"
psql -c "drop role if exists q5probe" -c "create role q5probe login password '${Q5_PROBE_PASSWORD}' in role pg_read_all_stats"
curl -fs -m 5 "http://${service}:9100/" > "$here/host/counters-at-start.json"

log "runner"
harness python runner.py --prereg preregistration.toml --log "/work/sessions/${session}/q5.jsonl" \
  --commits "/work/sessions/${session}/commits" --commits-host "$here/commits" \
  --warehouse "s3://${data}/q5/warehouse" --catalog "$catalog" \
  --probe "postgresql://q5probe@${catalog_host}:5432/lake?sslmode=require" \
  --probe-jdbc "jdbc:postgresql://${catalog_host}:5432/lake?sslmode=require&user=q5probe" \
  --role-m metalake --role-p polaris \
  --polaris-uri "http://${service}:8181/api/catalog" --polaris-warehouse q5 --counters "http://${service}:9100/" \
  "${measured_arg[@]}"
log "analysis"
harness python analyze.py --prereg preregistration.toml --log "/work/sessions/${session}/q5.jsonl" \
  --commits "/work/sessions/${session}/commits" --results "/work/sessions/${session}/results"

echo "{\"session\": \"${session}\", \"commit\": \"${commit}\", \"measured\": \"${measured:-design}\", \"ended\": \"$(date -u +%FT%TZ)\"}" \
  > "$here/ended.json"
log "ended: ${dest}"
