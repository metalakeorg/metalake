#!/usr/bin/env bash
# The harness end to end on tiny data, on a stand-in for AWS (PostgreSQL 17 and MinIO): the load, a pass and the plans of
# each case, and the comparisons. It checks that everything works; its times say nothing.
#
#   local-check.sh [scale factor]     the outputs stay in the volume q7-check, which the next run replaces
set -euo pipefail
export MSYS_NO_PATHCONV=1
sf=${1:-0.1}
clean() { docker rm -f q7-pg q7-minio >/dev/null 2>&1 || true; docker network rm q7net >/dev/null 2>&1 || true; }
trap clean EXIT
clean
docker volume rm -f q7-check >/dev/null
docker network create q7net >/dev/null
docker run -d --name q7-pg --network q7net -e POSTGRES_PASSWORD=q7 -e POSTGRES_DB=lake postgres:17 \
  -c track_commit_timestamp=on >/dev/null
docker run -d --name q7-minio --network q7net -u 0 -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
  cgr.dev/chainguard/minio:latest server /data >/dev/null

harness() {
  docker run --rm --network q7net --cap-add NET_ADMIN -v q7-check:/work -e PGPASSWORD=q7 -e Q7_S3_PORT=9000 \
    -e AWS_ENDPOINT_URL=http://q7-minio:9000 -e AWS_ENDPOINT=http://q7-minio:9000 -e AWS_ALLOW_HTTP=true \
    -e AWS_ACCESS_KEY_ID=minioadmin -e AWS_SECRET_ACCESS_KEY=minioadmin -e AWS_REGION=us-east-1 q7-harness "$@"
}
out=s3://q7check/q7 catalog=postgresql://postgres@q7-pg:5432/lake
until docker exec q7-pg pg_isready -q -U postgres -d lake; do sleep 1; done
harness python -c "import pyarrow.fs as f; f.S3FileSystem(endpoint_override='http://q7-minio:9000', allow_bucket_creation=True).create_dir('q7check')"
harness python seed.py generate --prereg preregistration.toml --out "$out" --work /work/generated --memory 2GB --scale-factor "$sf" 2>/dev/null
harness sh -c "mkdir -p /work/lake && cd /work/lake && python -c \"import metalake; metalake.init('$catalog', '$out/warehouse').close()\""
harness python seed.py load --prereg preregistration.toml --out "$out" --catalog "$catalog" 2>/dev/null

read -r order tables < <(harness python -c "
import json, pathlib, seed, tomllib
design = tomllib.loads(pathlib.Path('preregistration.toml').read_text())['design']
print(','.join(map(str, design['workload']['order'])), ','.join(seed.read_manifest('$out')['tables']))")
settings=(--set datafusion.runtime.memory_limit=2G --set datafusion.runtime.temp_directory=/work/spill
          --set datafusion.execution.target_partitions=8)
harness mkdir -p /work/spill
for what in run plans; do
  for case in A B; do
    status=0
    harness pass "$what" --case "$case" --data "$out/data" --tables "$tables" --catalog "$catalog" --queries /queries \
      --order "$order" "${settings[@]}" --results "/work/$what-$case" > "/tmp/q7-$what-$case.jsonl" || status=$?
    echo "$what $case: status $status, $(grep -cE '"event":"(query|plan)"' "/tmp/q7-$what-$case.jsonl") lines, $(grep -E '"event":"(query|plan)"' "/tmp/q7-$what-$case.jsonl" | grep -vc '"error":null' || true) failed"
  done
done
harness python compare.py results /work/run-A /work/run-B || true
harness python compare.py plans /work/plans-A /work/plans-B || true
