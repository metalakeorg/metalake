#!/bin/bash
# Q3's session on the engine host, launched through SSM by aws-run.sh once the testbed is applied. Everything runs
# in the harness image aws-run.sh built from the frozen commit and uploaded; the host only runs Docker. Cloned from
# Q2's, which stays as it ran.
#
#   aws-session.sh <session> <commit> <image sha256> <data bucket> <results bucket> <catalog host>
#                  <catalog secret ARN> [<sweeps per curve>]
#
# Nothing is lost: every output of the session lands in s3://<results bucket>/q3/<session>/ as it is written. A
# loop copies the session's directory there every minute, and a trap copies it once more however the session ends:
#
#   session.log            this script's whole output, the tools' included
#   image/                 the harness image's archive SHA-256 as checked here, and postgres:17's digest
#   q3.jsonl               the runner's log: each seeding and its check, each sweep, whether it counted
#   steps/                 each sweep's steps as q3-load wrote them, one file per attempt
#   results/               the analysis without the server's CPU (aws-run.sh analyzes again with it)
#   host/                  cloud-init's output, the host's facts and the catalog's settings
#   ended.json             written last, only when every step succeeded
set -euo pipefail

session=$1 commit=$2 digest=$3 data=$4 results=$5 catalog_host=$6 secret_arn=$7
sweeps=${8:-}
# The runner takes the design's sweeps from the pre-registration; fewer are named to it, and the session says so.
sweeps_arg=()
[[ -z "$sweeps" ]] || sweeps_arg=(--sweeps "$sweeps")
region=${AWS_REGION:-us-east-1}
work=/mnt/nvme/q3
here="$work/sessions/$session"
dest="s3://${results}/q3/${session}"
# Docker's images and the session's files on the instance's NVMe disk: never on the 30 GB root volume.
mountpoint -q /mnt/nvme || { echo "/mnt/nvme is not mounted: refusing to start"; exit 1; }
mkdir -p "$here"/{image,results,steps,host}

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

log "session ${session}, commit ${commit}, sweeps ${sweeps:-as designed}"
{ uname -a; nproc; free -g; df -h /mnt/nvme; lsblk; } > "$here/host/facts.txt" 2>&1 || true
curl -s -m 2 -X PUT http://169.254.169.254/latest/api/token -H "X-aws-ec2-metadata-token-ttl-seconds: 60" \
  | xargs -I{} curl -s -m 2 -H "X-aws-ec2-metadata-token: {}" \
      http://169.254.169.254/latest/meta-data/instance-type > "$here/host/instance-type.txt" || true

# 1. The harness image aws-run.sh built from the frozen commit and uploaded, checked by its SHA-256 before it loads.
log "harness image, archive sha256 ${digest}"
aws s3 cp --region "$region" --only-show-errors "${dest}/image/q3-harness.tar.gz" "$work/q3-harness.tar.gz"
archive=$(sha256sum "$work/q3-harness.tar.gz" | cut -d' ' -f1)
echo "$archive" > "$here/image/q3-harness.tar.gz.loaded-sha256"
[[ "$archive" == "$digest" ]] || { log "the archive downloaded is ${archive}, not ${digest}"; exit 1; }
gunzip -c "$work/q3-harness.tar.gz" | docker load > "$here/image/load.log"
docker image inspect --format '{{.Id}}' q3-harness > "$here/image/q3-harness.loaded-id"
docker pull -q postgres:17 > /dev/null
docker image inspect --format '{{index .RepoDigests 0}}' postgres:17 > "$here/image/postgres.digest"
sync_up

# The catalog's password from Secrets Manager, for this shell's commands only; the probe's, made here.
PGPASSWORD=$(aws secretsmanager get-secret-value --region "$region" --secret-id "$secret_arn" \
  --query SecretString --output text | python3 -c 'import json, sys; print(json.load(sys.stdin)["password"])')
export PGPASSWORD
probe_password=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
catalog="postgresql://metalake@${catalog_host}:5432/lake?sslmode=require"

# The image's tools on the host's network, with the work directory.
harness() {
  docker run --rm --network host -e PGPASSWORD -e AWS_REGION="$region" -e Q3_HARNESS_COMMIT="$commit" \
    -e Q3_IMAGE_SHA256="$digest" -v "$work:/work" -w /q3 q3-harness "$@"
}
psql() {
  docker run --rm --network host -e PGPASSWORD postgres:17 \
    psql "host=${catalog_host} dbname=lake user=metalake sslmode=require" -v ON_ERROR_STOP=1 -qAt "$@"
}

# 2. The catalog's settings recorded, the extension, and the probe's role. MetaLake's role is the catalog's owner,
# metalake, whose backends and statements alone the probe reads.
log "catalog"
psql -c "select version()" -c "show track_commit_timestamp" -c "show pg_stat_statements.track" -c "show jit" \
  -c "show max_connections" -c "show synchronous_commit" | tee "$here/host/postgres.txt"
psql -c "create extension if not exists pg_stat_statements"
psql -c "drop role if exists q3probe" -c "create role q3probe login password '${probe_password}' in role pg_read_all_stats"

# 3. The measured session: the runner seeds and checks each schema, sweeps in the seed's order and repeats a sweep that
# does not count; its log and each sweep's steps in the session's directory, so the minute's copy carries them.
log "runner"
harness python runner.py --prereg preregistration.toml --log "/work/sessions/${session}/q3.jsonl" \
  --steps "/work/sessions/${session}/steps" --warehouse "s3://${data}/q3/warehouse" --catalog "$catalog" \
  --probe "postgresql://q3probe:${probe_password}@${catalog_host}:5432/lake?sslmode=require" --role metalake \
  --probe-role q3probe "${sweeps_arg[@]}"
log "analysis, without the server's CPU"
harness python analyze.py --prereg preregistration.toml --log "/work/sessions/${session}/q3.jsonl" \
  --steps "/work/sessions/${session}/steps" --results "/work/sessions/${session}/results"

echo "{\"session\": \"${session}\", \"commit\": \"${commit}\", \"sweeps\": \"${sweeps:-design}\", \"ended\": \"$(date -u +%FT%TZ)\"}" \
  > "$here/ended.json"
log "ended: ${dest}"
