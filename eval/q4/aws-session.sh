#!/bin/bash
# Q4's session on the engine host, launched through SSM by aws-run.sh once the testbed is applied. Everything runs
# in the harness image aws-run.sh built from the frozen commit and uploaded; the host only runs Docker.
#
#   aws-session.sh <session> <commit> <image digest> <data bucket> <results bucket> <catalog host>
#                  <catalog secret ARN> [<levels> [<earlier session>]]
#
# With an earlier session, its q4.jsonl from the results bucket starts this session's log: the runner keeps its valid
# measured runs and runs the others. The runner itself is started again from its log, up to three times, if it stops.
#
# Nothing is lost: every output of the session lands in s3://<results bucket>/q4/<session>/ as it is written. A
# loop copies the session's directory there every minute, and a trap copies it once more however the session ends
# (the results bucket is versioned and the host may add to it, never delete):
#
#   session.log            this script's whole output, the tools' included (q1-scan's stderr through the runner's)
#   image/                 the harness image (docker save) aws-run.sh uploaded before the testbed existed, its
#                          archive SHA-256 as checked here, and postgres:17's
#   q4.jsonl               the runner's raw log, one line per run, flushed as each run ends
#   results/               the analysis: q4.json, q4.md, the figures
#   data/                  the levels' manifests and load reports (also kept in the data bucket)
#   host/                  cloud-init's output, the host's facts, its memory each minute (memory.log), Docker's
#                          events (docker-events.jsonl), and the kernel's, Docker's and the SSM agent's logs
#   resumed.json           the earlier session whose log this one resumes, and that log's SHA-256
#   ended.json             written last, only when every step succeeded
set -euo pipefail

session=$1 commit=$2 digest=$3 data=$4 results=$5 catalog_host=$6 secret_arn=$7
levels=${8:-1,10,100,1000}
earlier=${9:-}
region=${AWS_REGION:-us-east-1}
work=/mnt/nvme/q4
here="$work/sessions/$session"
dest="s3://${results}/q4/${session}"
out="s3://${data}/q4"
# The generator writes 1.11 TB through the instance's NVMe disk, a file at a time per process: never through the 30 GB root volume.
mountpoint -q /mnt/nvme || { echo "/mnt/nvme is not mounted: refusing to start"; exit 1; }
mkdir -p "$here"/{image,results,data,host}

# Everything this script and its children print, into session.log as well as SSM's own output.
exec > >(tee -a "$here/session.log") 2>&1
log() { echo "[$(date -u +%H:%M:%S)] $*"; }

sync_up() { aws s3 sync --region "$region" --only-show-errors "$here" "$dest" || true; }
(while sleep 60; do sync_up; done) &
syncer=$!
# A process killed leaves no trace of its own: the host's memory, Docker's events and the kernel's log keep the cause.
(while true; do
  { echo "# $(date -u +%FT%TZ)"; free -m; cat /proc/pressure/memory 2>/dev/null
    docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.CPUPerc}}'; } >> "$here/host/memory.log" 2>&1
  sleep 60
done) &
sampler=$!
docker events --format '{{json .}}' > "$here/host/docker-events.jsonl" 2>&1 &
events=$!
finish() {
  status=$?
  log "session exits with status ${status}"
  cp /var/log/cloud-init-output.log "$here/host/" 2>/dev/null || true
  dmesg -T > "$here/host/dmesg.txt" 2>&1 || true
  journalctl -k --no-pager > "$here/host/kernel.log" 2>&1 || true
  journalctl -u docker --no-pager > "$here/host/docker.log" 2>&1 || true
  journalctl -u amazon-ssm-agent --no-pager > "$here/host/ssm-agent.log" 2>&1 || true
  kill "$syncer" "$sampler" "$events" 2>/dev/null || true
  sync_up
}
trap finish EXIT

log "session ${session}, commit ${commit}, levels ${levels}"
{ uname -a; nproc; free -g; df -h /mnt/nvme; lsblk; } > "$here/host/facts.txt" 2>&1 || true
curl -s -m 2 -X PUT http://169.254.169.254/latest/api/token -H "X-aws-ec2-metadata-token-ttl-seconds: 60" \
  | xargs -I{} curl -s -m 2 -H "X-aws-ec2-metadata-token: {}" \
      http://169.254.169.254/latest/meta-data/instance-type > "$here/host/instance-type.txt" || true

# 1. The harness image aws-run.sh built from the frozen commit and uploaded: the very file checked by its SHA-256
# before it is loaded. (An image's Id is no check across hosts: Docker Desktop's containerd store gives the index's
# digest, this host's Docker the configuration's. Both are recorded.)
log "harness image, archive sha256 ${digest}"
aws s3 cp --region "$region" --only-show-errors "${dest}/image/q4-harness.tar.gz" "$work/q4-harness.tar.gz"
archive=$(sha256sum "$work/q4-harness.tar.gz" | cut -d' ' -f1)
echo "$archive" > "$here/image/q4-harness.tar.gz.loaded-sha256"
[[ "$archive" == "$digest" ]] || { log "the archive downloaded is ${archive}, not ${digest}"; exit 1; }
gunzip -c "$work/q4-harness.tar.gz" | docker load > "$here/image/load.log"
docker image inspect --format '{{.Id}}' q4-harness > "$here/image/q4-harness.loaded-id"
docker pull -q postgres:17 > /dev/null
docker image inspect --format '{{index .RepoDigests 0}}' postgres:17 > "$here/image/postgres.digest"
sync_up

# The catalog's password from Secrets Manager, for this shell's commands only; the probe's, made here.
PGPASSWORD=$(aws secretsmanager get-secret-value --region "$region" --secret-id "$secret_arn" \
  --query SecretString --output text | python3 -c 'import json, sys; print(json.load(sys.stdin)["password"])')
export PGPASSWORD
probe_password=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
catalog="postgresql://metalake@${catalog_host}:5432/lake?sslmode=require"

# Python's tools in the image, on the host's network, with the work directory and Docker's socket (the runner
# starts q1-scan's container beside its own).
harness() {
  docker run --rm --network host -e PGPASSWORD -e AWS_REGION="$region" -e Q1_HARNESS_COMMIT="$commit" \
    -v "$work:/work" -v /var/run/docker.sock:/var/run/docker.sock -w /q4 q4-harness "$@"
}
psql() {
  docker run --rm --network host -e PGPASSWORD postgres:17 \
    psql "host=${catalog_host} dbname=lake user=metalake sslmode=require" -v ON_ERROR_STOP=1 -qAt "$@"
}

# 2. The catalog: the extension, the probe's role, then the lake.
log "catalog"
psql -c "select version()" -c "show track_commit_timestamp" -c "show pg_stat_statements.track" | tee "$here/host/postgres.txt"
psql -c "create extension if not exists pg_stat_statements"
psql -c "drop role if exists q4probe" -c "create role q4probe login password '${probe_password}' in role pg_read_all_stats"
mkdir -p "$work/lake-$session"
harness sh -c "cd /work/lake-${session} && python -c \"import metalake; metalake.init('${catalog}', '${out}/warehouse').close()\""

# 3. Generation (a file already in the data bucket with its recorded size is kept) and the load phase, level by level.
labels=()
for level in ${levels//,/ }; do
  log "level ${level} GB: generate"
  harness python generate.py --prereg preregistration.toml --level "$level" --out "$out" --work /work/gen
  log "level ${level} GB: seed"
  harness python seed.py --prereg preregistration.toml --catalog "$catalog" --out "$out" --level "$level"
  labels+=("${level}gb")
  aws s3 cp --region "$region" --only-show-errors "$out/manifests/level=${level}gb.json" "$here/data/"
  aws s3 cp --region "$region" --only-show-errors "$out/seeding/level=${level}gb.json" "$here/data/seeding-${level}gb.json"
  sync_up
done
harness python seed.py --prereg preregistration.toml --catalog "$catalog" --out "$out" \
  --across "$(IFS=,; echo "${labels[*]}")" | tee "$here/data/footers-across.json"

# 4. The measured session, its log in the session's directory so that the minute's copy carries each run; then the
# analysis. q1-scan's container reaches RDS and S3 on their own ports.
if [[ -n "$earlier" ]]; then
  log "resuming session ${earlier}'s log"
  aws s3 cp --region "$region" --only-show-errors "s3://${results}/q4/${earlier}/q4.jsonl" "$here/q4.jsonl"
  printf '{"earlier": "%s", "q4_jsonl_sha256": "%s", "lines": %d}\n' "$earlier" \
    "$(sha256sum "$here/q4.jsonl" | cut -d' ' -f1)" "$(wc -l < "$here/q4.jsonl")" > "$here/resumed.json"
  sync_up
fi
log "runner"
printf 'AWS_REGION=%s\n' "$region" > "$work/scan.env"
attempt=1
until harness python runner.py --prereg preregistration.toml --log "/work/sessions/${session}/q4.jsonl" --out "$out" \
  --probe "postgresql://q4probe:${probe_password}@${catalog_host}:5432/lake?sslmode=require" \
  --scan-catalog "$catalog" --container-env-file /work/scan.env --pg-port 5432 --s3-port 443; do
  status=$?
  ((attempt < 3)) || exit "$status"
  attempt=$((attempt + 1))
  log "runner exits with status ${status}; attempt ${attempt} resumes from its log"
  docker ps -aq --filter name=q1-scan- | xargs -r docker rm -f > /dev/null
done
log "analysis"
harness python analyze.py --prereg preregistration.toml --log "/work/sessions/${session}/q4.jsonl" \
  --results "/work/sessions/${session}/results"

echo "{\"session\": \"${session}\", \"commit\": \"${commit}\", \"levels\": \"${levels}\", \"ended\": \"$(date -u +%FT%TZ)\"}" \
  > "$here/ended.json"
log "ended: ${dest}"
