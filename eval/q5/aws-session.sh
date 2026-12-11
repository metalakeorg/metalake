#!/bin/bash
# Q5's session on the engine host, launched through SSM by aws-run.sh once the service host has Polaris up. Everything
# runs in the harness image aws-run.sh built from the frozen commit and uploaded; the host only runs Docker. Cloned
# from Q3's, which stays as it ran.
#
#   aws-session.sh <session> <commit> <image sha256> <data bucket> <results bucket> <catalog host>
#                  <catalog secret ARN> <service address> <parameter> [<measured commits>]
#
# Nothing is lost: every output of the session lands in s3://<results bucket>/q5/<session>/ as it is written. A
# loop copies the session's directory there every minute, and a trap copies it once more however the session ends:
#
#   session.log            this script's whole output, the tools' included
#   image/                 the harness image's archive SHA-256 as checked here, and postgres:17's digest
#   q5.jsonl               the runner's log: each block's seeding, run, check and whether it counted
#   commits/               each block's commits as its client wrote them, one file per attempt
#   results/               the analysis
#   host/                  cloud-init's output, the host's facts and the catalog's settings
#   ended.json             written last, only when every step succeeded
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

# 1. The harness image aws-run.sh built from the frozen commit and uploaded, checked by its SHA-256 before it loads.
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

# The catalog's password from Secrets Manager and Polaris's credential from the service host, for this shell only.
PGPASSWORD=$(aws secretsmanager get-secret-value --region "$region" --secret-id "$secret_arn" \
  --query SecretString --output text | python3 -c 'import json, sys; print(json.load(sys.stdin)["password"])')
Q5_POLARIS_CREDENTIAL=$(aws ssm get-parameter --region "$region" --name "$parameter" --with-decryption \
  --query Parameter.Value --output text)
Q5_PROBE_PASSWORD=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
export PGPASSWORD Q5_POLARIS_CREDENTIAL Q5_PROBE_PASSWORD
catalog="postgresql://metalake@${catalog_host}:5432/lake?sslmode=require"

# The runner in the image on the host's network, with Docker's socket: it starts each client in a container of its
# own on the default bridge, whose counters then hold that client's traffic alone.
harness() {
  docker run --rm --network host -e PGPASSWORD -e Q5_POLARIS_CREDENTIAL -e Q5_PROBE_PASSWORD -e AWS_REGION="$region" \
    -v "$work:/work" -v /var/run/docker.sock:/var/run/docker.sock -w /q5 q5-harness "$@"
}
psql() {
  docker run --rm --network host -e PGPASSWORD postgres:17 \
    psql "host=${catalog_host} dbname=lake user=metalake sslmode=require" -v ON_ERROR_STOP=1 -qAt "$@"
}

# 2. The catalog's settings recorded, the extension, and the probe's role.
log "catalog"
psql -c "select version()" -c "show track_commit_timestamp" -c "show pg_stat_statements.track" -c "show jit" \
  -c "show max_connections" -c "show synchronous_commit" | tee "$here/host/postgres.txt"
psql -c "create extension if not exists pg_stat_statements"
psql -c "drop role if exists q5probe" -c "create role q5probe login password '${Q5_PROBE_PASSWORD}' in role pg_read_all_stats"
curl -fs -m 5 "http://${service}:9100/" > "$here/host/counters-at-start.json"

# 3. The measured session.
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
