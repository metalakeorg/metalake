#!/bin/bash
# Q1's session on the engine host, run through SSM once the testbed is applied. Everything happens in the harness
# image, built here from the pinned commit; the host only runs Docker.
#
#   aws-session.sh <commit> <data bucket> <results bucket> <catalog host> <catalog secret ARN> [<levels>]
#
#   1. the harness at <commit>, its image built
#   2. the catalog prepared: pg_stat_statements, the probe's role q1probe, metalake init
#   3. each level generated (or found, already in the data bucket) and seeded, then the footers checked across
#   4. the runner's session, then the analysis
#   5. the log and the results copied to s3://<results bucket>/q1/<session>/, then a marker that says it ended
#
# The data bucket outlives the testbed, so a later session finds the levels already generated: the generator keeps
# a file already uploaded with its recorded size. The catalog does not: each session seeds a fresh one.
set -euo pipefail

commit=$1 data=$2 results=$3 catalog_host=$4 secret_arn=$5
levels=${6:-1,10,100}
region=${AWS_REGION:-us-east-1}
session=$(date -u +%Y%m%dT%H%M%SZ)
work=/mnt/nvme/q1
out="s3://${data}/q1"
mkdir -p "$work"
log() { echo "[$(date -u +%H:%M:%S)] $*"; }

# 1. The harness at the pinned commit.
log "harness at ${commit}"
rm -rf "$work/repo" && git clone --quiet https://github.com/metalakeorg/metalake.git "$work/repo"
git -C "$work/repo" checkout --quiet "$commit"
docker build -q -t q1-harness "$work/repo/eval/q1" >/dev/null

# The catalog's password, from Secrets Manager, for this shell's commands only; the probe's, made here.
PGPASSWORD=$(aws secretsmanager get-secret-value --region "$region" --secret-id "$secret_arn" \
  --query SecretString --output text | python3 -c 'import json, sys; print(json.load(sys.stdin)["password"])')
export PGPASSWORD
probe_password=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
catalog="postgresql://metalake@${catalog_host}:5432/lake?sslmode=require"

# Python's tools, in the image, on the host's network, with the work directory and Docker's socket (the runner
# starts q1-scan's container beside it).
harness() {
  docker run --rm --network host -e PGPASSWORD -e AWS_REGION="$region" -e Q1_HARNESS_COMMIT="$commit" \
    -v "$work:/work" -v /var/run/docker.sock:/var/run/docker.sock -w /q1 q1-harness "$@"
}
psql() {
  docker run --rm --network host -e PGPASSWORD postgres:17 \
    psql "host=${catalog_host} dbname=lake user=metalake sslmode=require" -v ON_ERROR_STOP=1 -qAt "$@"
}

# 2. The catalog: the extension, the probe's role, then the lake.
log "catalog"
psql -c "create extension if not exists pg_stat_statements"
psql -c "drop role if exists q1probe" -c "create role q1probe login password '${probe_password}' in role pg_read_all_stats"
harness sh -c "cd /work && python -c \"import metalake; metalake.init('${catalog}', '${out}/warehouse').close()\""

# 3. Generation and seeding, level by level; then footers across the levels.
labels=()
for level in ${levels//,/ }; do
  log "level ${level} GB: generate"
  harness python generate.py --prereg preregistration.toml --level "$level" --out "$out" --work /work/gen
  log "level ${level} GB: seed"
  harness python seed.py --prereg preregistration.toml --catalog "$catalog" --out "$out" --level "$level"
  labels+=("${level}gb")
done
harness python seed.py --prereg preregistration.toml --catalog "$catalog" --out "$out" \
  --across "$(IFS=,; echo "${labels[*]}")"

# 4. The measured session and its analysis. q1-scan's container reaches RDS and S3 by their own ports.
log "runner"
printf 'AWS_REGION=%s\n' "$region" > "$work/scan.env"
harness python runner.py --prereg preregistration.toml --log "/work/q1-${session}.jsonl" --out "$out" \
  --probe "postgresql://q1probe:${probe_password}@${catalog_host}:5432/lake?sslmode=require" \
  --scan-catalog "$catalog" --container-env-file /work/scan.env --pg-port 5432 --s3-port 443
log "analysis"
harness python analyze.py --prereg preregistration.toml --log "/work/q1-${session}.jsonl" --results /work/results

# 5. Into the results bucket, which outlives the testbed.
dest="s3://${results}/q1/${session}"
aws s3 cp --region "$region" "$work/q1-${session}.jsonl" "$dest/q1.jsonl"
aws s3 cp --region "$region" --recursive "$work/results" "$dest/results"
echo "{\"session\": \"${session}\", \"commit\": \"${commit}\", \"levels\": \"${levels}\"}" \
  | aws s3 cp --region "$region" - "$dest/ended.json"
log "ended: ${dest}"
