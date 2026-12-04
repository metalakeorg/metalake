#!/bin/bash
# Q2's session on the engine host, launched through SSM by aws-run.sh once the testbed is applied. Everything runs
# in the harness image aws-run.sh built from the frozen commit and uploaded; the host only runs Docker. Cloned from
# Q1's, which stays as it ran.
#
#   aws-session.sh <session> <commit> <image sha256> <data bucket> <results bucket> <catalog host>
#                  <catalog secret ARN> [<sizes>]
#
# Nothing is lost: every output of the session lands in s3://<results bucket>/q2/<session>/ as it is written. A
# loop copies the session's directory there every minute, and a trap copies it once more however the session ends
# (the results bucket is versioned and the host may add to it, never delete):
#
#   session.log            this script's whole output, the tools' included
#   image/                 the harness image (docker save) aws-run.sh uploaded before the testbed existed, its
#                          archive SHA-256 as checked here, and postgres:17's
#   data/                  each size's seeding report: both formats' seeding, their plans of the pruned query, and
#                          the check of every file of both against the design (q2-plan seed)
#   q2.jsonl               the runner's raw log, one line per run, flushed as each run ends
#   results/               the analysis: q2.json, q2.md, the figures
#   host/                  cloud-init's output and the host's facts
#   ended.json             written last, only when every step succeeded
set -euo pipefail

session=$1 commit=$2 digest=$3 data=$4 results=$5 catalog_host=$6 secret_arn=$7
design_sizes=1000,10000,100000,1000000,10000000
sizes=${8:-$design_sizes}
# The runner takes the design's sizes from the pre-registration; others are named to it, and the session says so.
sizes_arg=()
[[ "$sizes" == "$design_sizes" ]] || sizes_arg=(--sizes "$sizes")
region=${AWS_REGION:-us-east-1}
work=/mnt/nvme/q2
here="$work/sessions/$session"
dest="s3://${results}/q2/${session}"
out="s3://${data}/q2"
# Docker's images and the session's files on the instance's NVMe disk: never on the 30 GB root volume.
mountpoint -q /mnt/nvme || { echo "/mnt/nvme is not mounted: refusing to start"; exit 1; }
mkdir -p "$here"/{image,results,data,host}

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

log "session ${session}, commit ${commit}, sizes ${sizes}"
{ uname -a; nproc; free -g; df -h /mnt/nvme; lsblk; } > "$here/host/facts.txt" 2>&1 || true
curl -s -m 2 -X PUT http://169.254.169.254/latest/api/token -H "X-aws-ec2-metadata-token-ttl-seconds: 60" \
  | xargs -I{} curl -s -m 2 -H "X-aws-ec2-metadata-token: {}" \
      http://169.254.169.254/latest/meta-data/instance-type > "$here/host/instance-type.txt" || true

# 1. The harness image aws-run.sh built from the frozen commit and uploaded: the very file checked by its SHA-256
# before it is loaded. (An image's Id is no check across hosts; both Ids are recorded.)
log "harness image, archive sha256 ${digest}"
aws s3 cp --region "$region" --only-show-errors "${dest}/image/q2-harness.tar.gz" "$work/q2-harness.tar.gz"
archive=$(sha256sum "$work/q2-harness.tar.gz" | cut -d' ' -f1)
echo "$archive" > "$here/image/q2-harness.tar.gz.loaded-sha256"
[[ "$archive" == "$digest" ]] || { log "the archive downloaded is ${archive}, not ${digest}"; exit 1; }
gunzip -c "$work/q2-harness.tar.gz" | docker load > "$here/image/load.log"
docker image inspect --format '{{.Id}}' q2-harness > "$here/image/q2-harness.loaded-id"
docker pull -q postgres:17 > /dev/null
docker image inspect --format '{{index .RepoDigests 0}}' postgres:17 > "$here/image/postgres.digest"
sync_up

# The catalog's password from Secrets Manager, for this shell's commands only; the probe's, made here.
PGPASSWORD=$(aws secretsmanager get-secret-value --region "$region" --secret-id "$secret_arn" \
  --query SecretString --output text | python3 -c 'import json, sys; print(json.load(sys.stdin)["password"])')
export PGPASSWORD
probe_password=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
catalog="postgresql://metalake@${catalog_host}:5432/lake?sslmode=require"

# The image's tools on the host's network, with the work directory and Docker's socket (the runner starts each run's
# container beside its own). The first argument is the entry: python, q2-plan or sh.
harness() {
  local entry=$1; shift
  docker run --rm --network host -e PGPASSWORD -e AWS_REGION="$region" -e Q2_HARNESS_COMMIT="$commit" \
    -e Q2_IMAGE_SHA256="$digest" -v "$work:/work" -v /var/run/docker.sock:/var/run/docker.sock -w /q2 \
    --entrypoint "$entry" q2-harness "$@"
}
psql() {
  docker run --rm --network host -e PGPASSWORD postgres:17 \
    psql "host=${catalog_host} dbname=lake user=metalake sslmode=require" -v ON_ERROR_STOP=1 -qAt "$@"
}

# 2. The catalog: the extension, the probe's role, then the lake. MetaLake's role is the catalog's owner, metalake,
# whose statements alone the probe counts.
log "catalog"
psql -c "select version()" -c "show track_commit_timestamp" -c "show pg_stat_statements.track" -c "show jit" \
  | tee "$here/host/postgres.txt"
psql -c "create extension if not exists pg_stat_statements"
psql -c "drop role if exists q2probe" -c "create role q2probe login password '${probe_password}' in role pg_read_all_stats"
mkdir -p "$work/lake-$session"
harness sh -c "cd /work/lake-${session} && python -c \"import metalake; metalake.init('${catalog}', '${out}/warehouse').close()\""

# 3. Seeding, size by size: both formats written from the design, then each read back file by file against it.
# q2-plan exits 1 when a format does not hold the design's files, which ends the session here. A Delta table already
# in the data bucket is kept only when it holds them.
for size in ${sizes//,/ }; do
  log "size ${size}: seed and check"
  harness q2-plan seed --size "$size" --out "$out" --catalog "$catalog" | tee "$here/data/seed-${size}.json"
  python3 -c 'import json, sys; d = json.load(open(sys.argv[1])); print("seeded in %.0f s, ok %s" % (d["seconds"], d["ok"]))' \
    "$here/data/seed-${size}.json"
  sync_up
done

# 4. The measured session, its log in the session's directory so that the minute's copy carries each run; then the
# analysis. Each run's container reaches RDS and S3 on their own ports, and counts its bytes there.
log "runner"
printf 'AWS_REGION=%s\n' "$region" > "$work/run.env"
harness python runner.py --prereg preregistration.toml --log "/work/sessions/${session}/q2.jsonl" --out "$out" \
  --probe "postgresql://q2probe:${probe_password}@${catalog_host}:5432/lake?sslmode=require" --role metalake \
  --catalog "$catalog" --image q2-harness --container-env-file /work/run.env --pg-port 5432 --s3-port 443 \
  "${sizes_arg[@]}"
log "analysis"
harness python analyze.py --prereg preregistration.toml --log "/work/sessions/${session}/q2.jsonl" \
  --results "/work/sessions/${session}/results"

echo "{\"session\": \"${session}\", \"commit\": \"${commit}\", \"sizes\": \"${sizes}\", \"ended\": \"$(date -u +%FT%TZ)\"}" \
  > "$here/ended.json"
log "ended: ${dest}"
