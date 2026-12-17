#!/bin/bash
# Q6's session on the engine host, launched through SSM by aws-run.sh once the testbed is applied. Everything runs
# in the harness image aws-run.sh built from the frozen commit and uploaded; the host only runs Docker. Cloned from
# Q2's, which stays as it ran.
#
#   aws-session.sh <session> <commit> <image sha256> <data bucket> <results bucket> <catalog host>
#                  <catalog secret ARN> [<runner's options for a pilot>...]
#
# Nothing is lost: every output of the session lands in s3://<results bucket>/q6/<session>/ as it is written. A
# loop copies the session's directory there every minute, and a trap copies it once more however the session ends
# (the results bucket is versioned and the host may add to it, never delete):
#
#   session.log            this script's whole output, the tools' included
#   image/                 the harness image (docker save) aws-run.sh uploaded before the testbed existed, its
#                          archive SHA-256 as checked here, and postgres:17's
#   q6.jsonl               the runner's raw log: a line per table seeded, per run and per block, flushed as each ends
#   stderr/                each client's own log
#   results/               the analysis: q6.json, q6.md, the figures
#   host/                  cloud-init's output and the host's facts
#   ended.json             written last, only when every step succeeded
set -euo pipefail

session=$1 commit=$2 digest=$3 data=$4 results=$5 catalog_host=$6 secret_arn=$7
pilot=("${@:8}")
region=${AWS_REGION:-us-east-1}
work=/mnt/nvme/q6
here="$work/sessions/$session"
dest="s3://${results}/q6/${session}"
out="s3://${data}/q6"
# Docker's images and the session's files on the instance's NVMe disk: never on the 30 GB root volume.
mountpoint -q /mnt/nvme || { echo "/mnt/nvme is not mounted: refusing to start"; exit 1; }
mkdir -p "$here"/{image,results,host}

# Everything this script and its children print, into session.log as well as SSM's own output.
exec > >(tee -a "$here/session.log") 2>&1
log() { echo "[$(date -u +%H:%M:%S)] $*"; }

sync_up() { aws s3 sync --region "$region" --only-show-errors "$here" "$dest" || true; }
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

log "session ${session}, commit ${commit}, pilot options: ${pilot[*]:-none, as designed}"
{ uname -a; nproc; free -g; df -h /mnt/nvme; lsblk; } > "$here/host/facts.txt" 2>&1 || true
curl -s -m 2 -X PUT http://169.254.169.254/latest/api/token -H "X-aws-ec2-metadata-token-ttl-seconds: 60" \
  | xargs -I{} curl -s -m 2 -H "X-aws-ec2-metadata-token: {}" \
      http://169.254.169.254/latest/meta-data/instance-type > "$here/host/instance-type.txt" || true

# 1. The harness image aws-run.sh built from the frozen commit and uploaded: the very file checked by its SHA-256
# before it is loaded. (An image's Id is no check across hosts; both Ids are recorded.)
log "harness image, archive sha256 ${digest}"
aws s3 cp --region "$region" --only-show-errors "${dest}/image/q6-harness.tar.gz" "$work/q6-harness.tar.gz"
archive=$(sha256sum "$work/q6-harness.tar.gz" | cut -d' ' -f1)
echo "$archive" > "$here/image/q6-harness.tar.gz.loaded-sha256"
[[ "$archive" == "$digest" ]] || { log "the archive downloaded is ${archive}, not ${digest}"; exit 1; }
gunzip -c "$work/q6-harness.tar.gz" | docker load > "$here/image/load.log"
docker image inspect --format '{{.Id}}' q6-harness > "$here/image/q6-harness.loaded-id"
docker pull -q postgres:17 > /dev/null
docker image inspect --format '{{index .RepoDigests 0}}' postgres:17 > "$here/image/postgres.digest"
sync_up

# The catalog's password from Secrets Manager, for this shell's commands only; the probe's, made here.
PGPASSWORD=$(aws secretsmanager get-secret-value --region "$region" --secret-id "$secret_arn" \
  --query SecretString --output text | python3 -c 'import json, sys; print(json.load(sys.stdin)["password"])')
export PGPASSWORD
Q6_PROBE_PASSWORD=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
export Q6_PROBE_PASSWORD
catalog="postgresql://metalake@${catalog_host}:5432/lake?sslmode=require"

# The runner and the analyzer on the host's network, with the work directory and Docker's socket: the runner starts each
# block's client beside its own container. The clients reach RDS and S3 on their own ports.
harness() {
  docker run --rm --network host -e PGPASSWORD -e Q6_PROBE_PASSWORD -e AWS_REGION="$region" -e Q6_HARNESS_COMMIT="$commit" \
    -e Q6_ICEBERG_JDBC="jdbc:postgresql://${catalog_host}:5432/iceberg?sslmode=require" -e Q6_ICEBERG_USER=metalake \
    -v "$work:/work" -v /var/run/docker.sock:/var/run/docker.sock -w /q6 q6-harness "$@"
}
psql() {
  docker run --rm --network host -e PGPASSWORD postgres:17 \
    psql "host=${catalog_host} dbname=lake user=metalake sslmode=require" -v ON_ERROR_STOP=1 -qAt "$@"
}

# 2. The catalog: the extension, the probe's role, and a database for Iceberg's JdbcCatalog. Each lake is made by the seeding.
# MetaLake's role is the catalog's owner, metalake, whose statements alone the probe counts.
log "catalog"
psql -c "select version()" -c "show track_commit_timestamp" -c "show pg_stat_statements.track" -c "show jit" \
  | tee "$here/host/postgres.txt"
psql -c "create extension if not exists pg_stat_statements"
psql -c "drop role if exists q6probe" -c "create role q6probe login password '${Q6_PROBE_PASSWORD}' in role pg_read_all_stats"
psql -c "create database iceberg"

# 3. The session: the tables seeded and checked, then the blocks. Live objects already in the data bucket are kept when
# they are the design's; an orphan of an earlier session is deleted before the table is used.
#
# A pilot may try several configurations over the same tables: its options, then `then` and the next ones. The first seeds;
# configuration n writes q6-<n>.jsonl and results-<n>/.
run() {
  local suffix=$1 status=0; shift
  log "runner${suffix}: ${*:-as designed}"
  harness python runner.py --prereg preregistration.toml --log "/work/sessions/${session}/q6${suffix}.jsonl" --out "$out" \
    --catalog "$catalog" --role metalake \
    --probe "postgresql://q6probe@${catalog_host}:5432/lake?sslmode=require" "$@" || status=$?
  log "analysis${suffix}"
  harness python analyze.py --prereg preregistration.toml --log "/work/sessions/${session}/q6${suffix}.jsonl" \
    --results "/work/sessions/${session}/results${suffix}"
  ((status == 0)) || { log "the runner ended with status ${status}"; exit "$status"; }
}
options=() n=1 suffix=""
for word in "${pilot[@]}" then; do
  if [[ "$word" == then ]]; then
    run "$suffix" "${options[@]}"
    n=$((n + 1)) suffix="-$n" options=(--seeded)
  else
    options+=("$word")
  fi
done

echo "{\"session\": \"${session}\", \"commit\": \"${commit}\", \"pilot\": \"${pilot[*]}\", \"ended\": \"$(date -u +%FT%TZ)\"}" \
  > "$here/ended.json"
log "ended: ${dest}"
