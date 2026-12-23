#!/bin/bash
# Q7's session on the engine host, launched through SSM by aws-run.sh once the testbed is applied. Everything runs
# in the harness image aws-run.sh built from the session's commit and uploaded; the host only runs Docker.
#
#   aws-session.sh <session> <commit> <image sha256> <data bucket> <results bucket> <catalog host>
#                  <catalog secret ARN> <step>
#
# <step> is one of:
#   seed    TPC-DS's tables generated, or checked if the data bucket has them, then loaded in MetaLake
#   trial   the same, then the director's trial, which settles the draft's [open] items
#   run     the same, then the measured session, as the pre-registration sets it
#
# Nothing is lost: every output of the session lands in s3://<results bucket>/q7/<session>/ as it is written. A
# loop copies the session's directory there every minute, and a trap copies it once more however the session ends
# (the results bucket is versioned and the host may add to it, never delete):
#
#   session.log            this script's whole output, the tools' included
#   image/                 the harness image (docker save), its archive's SHA-256 as checked here, and postgres:17's
#   seeding/               the generation's report and the load's, and the data's manifest
#   q7.jsonl               the director's log: a line per pass, flushed as each ends
#   runs/                  each pass's results, its plans and its own log
#   host/                  cloud-init's output and the host's facts
#   ended.json             written last, only when every step succeeded
set -euo pipefail

session=$1 commit=$2 digest=$3 data=$4 results=$5 catalog_host=$6 secret_arn=$7
step=$8
case "$step" in seed|trial|run) ;; *) echo "no step ${step}"; exit 2 ;; esac
region=${AWS_REGION:-us-east-1}
work=/mnt/nvme/q7
here="$work/sessions/$session"
dest="s3://${results}/q7/${session}"
out="s3://${data}/q7"
# Docker's images and the session's files on the instance's NVMe disk: never on the 30 GB root volume.
mountpoint -q /mnt/nvme || { echo "/mnt/nvme is not mounted: refusing to start"; exit 1; }
mkdir -p "$here"/{image,seeding,host}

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

log "session ${session}, commit ${commit}, step ${step}"
{ uname -a; nproc; free -g; df -h /mnt/nvme; lsblk; } > "$here/host/facts.txt" 2>&1 || true
curl -s -m 2 -X PUT http://169.254.169.254/latest/api/token -H "X-aws-ec2-metadata-token-ttl-seconds: 60" \
  | xargs -I{} curl -s -m 2 -H "X-aws-ec2-metadata-token: {}" \
      http://169.254.169.254/latest/meta-data/instance-type > "$here/host/instance-type.txt" || true

# 1. The harness image aws-run.sh built from the session's commit and uploaded: the very file checked by its SHA-256
# before it is loaded. (An image's Id is no check across hosts; both Ids are recorded.)
log "harness image, archive sha256 ${digest}"
aws s3 cp --region "$region" --only-show-errors "${dest}/image/q7-harness.tar.gz" "$work/q7-harness.tar.gz"
archive=$(sha256sum "$work/q7-harness.tar.gz" | cut -d' ' -f1)
echo "$archive" > "$here/image/q7-harness.tar.gz.loaded-sha256"
[[ "$archive" == "$digest" ]] || { log "the archive downloaded is ${archive}, not ${digest}"; exit 1; }
gunzip -c "$work/q7-harness.tar.gz" | docker load > "$here/image/load.log"
docker image inspect --format '{{.Id}}' q7-harness > "$here/image/q7-harness.loaded-id"
docker pull -q postgres:17 > /dev/null
docker image inspect --format '{{index .RepoDigests 0}}' postgres:17 > "$here/image/postgres.digest"
sync_up

# The catalog's password from Secrets Manager, for this shell's commands only.
PGPASSWORD=$(aws secretsmanager get-secret-value --region "$region" --secret-id "$secret_arn" \
  --query SecretString --output text | python3 -c 'import json, sys; print(json.load(sys.stdin)["password"])')
export PGPASSWORD
Q7_PROBE_PASSWORD=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
export Q7_PROBE_PASSWORD
catalog="postgresql://metalake@${catalog_host}:5432/lake?sslmode=require"

harness() {
  docker run --rm --network host -e PGPASSWORD -e AWS_REGION="$region" -v "$work:/work" -w /q7 q7-harness "$@"
}
psql() {
  docker run --rm --network host -e PGPASSWORD postgres:17 \
    psql "host=${catalog_host} dbname=lake user=metalake sslmode=require" -v ON_ERROR_STOP=1 -qAt "$@"
}

# 2. The catalog: the extension, then the lake.
log "catalog"
psql -c "select version()" -c "show track_commit_timestamp" -c "show pg_stat_statements.track" -c "show jit" \
  | tee "$here/host/postgres.txt"
psql -c "create extension if not exists pg_stat_statements"
psql -c "drop role if exists q7probe" -c "create role q7probe login password '${Q7_PROBE_PASSWORD}' in role pg_read_all_stats"
mkdir -p "$work/lake-$session"
harness sh -c "cd /work/lake-${session} && python -c \"import metalake; metalake.init('${catalog}', '${out}/warehouse').close()\""

# 3. The data: in S3 once for every session, and in this session's lake.
log "seed: generate"
harness python seed.py generate --prereg preregistration.toml --out "$out" --work /work/generated \
  | tee "$here/seeding/generate.json"
aws s3 cp --region "$region" --only-show-errors "$out/manifest.json" "$here/seeding/manifest.json"
log "seed: load"
harness python seed.py load --prereg preregistration.toml --out "$out" --catalog "$catalog" | tee "$here/seeding/load.json"

# 4. The passes. The director runs on the host's network with Docker's socket, and starts each pass beside itself.
if [[ "$step" != seed ]]; then
  log "director: ${step}"
  options=()
  [[ "$step" == trial ]] && options=(--trial)
  docker run --rm --network host -e PGPASSWORD -e Q7_PROBE_PASSWORD -e AWS_REGION="$region" -e Q7_HARNESS_COMMIT="$commit" \
    -e Q7_IMAGE_SHA256="$digest" -v "$work:/work" -v /var/run/docker.sock:/var/run/docker.sock -w /q7 q7-harness \
    python director.py --prereg preregistration.toml --log "/work/sessions/${session}/q7.jsonl" \
      --runs "/work/sessions/${session}/runs" --work /work --volume "$work:/work" --out "$out" --catalog "$catalog" \
      --probe "postgresql://q7probe@${catalog_host}:5432/lake?sslmode=require" "${options[@]}"
fi

echo "{\"session\": \"${session}\", \"commit\": \"${commit}\", \"step\": \"${step}\", \"ended\": \"$(date -u +%FT%TZ)\"}" \
  > "$here/ended.json"
log "ended: ${dest}"
