#!/usr/bin/env bash
# The harness end to end on tiny data, on a stand-in for AWS (PostgreSQL 17 and MinIO): the load, then the director's
# trial with one measured pair. It checks that everything works; its times say nothing.
#
#   local-check.sh [scale factor] [queries]     `all` for the 99; the outputs stay in the volume q7-check, which the next
#                                               run replaces
set -euo pipefail
export MSYS_NO_PATHCONV=1
sf=${1:-0.1} queries=${2:-96,7,39,1,90,95,14,61}
[[ "$queries" == all ]] && queries=
clean() { docker rm -f q7-pg q7-minio >/dev/null 2>&1 || true; docker network rm q7net >/dev/null 2>&1 || true; }
trap clean EXIT
clean
docker volume rm -f q7-check >/dev/null
docker network create q7net >/dev/null
docker run -d --name q7-pg --network q7net -e POSTGRES_PASSWORD=q7 -e POSTGRES_DB=lake postgres:17 \
  -c track_commit_timestamp=on -c shared_preload_libraries=pg_stat_statements >/dev/null
docker run -d --name q7-minio --network q7net -u 0 -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
  cgr.dev/chainguard/minio:latest server /data >/dev/null

harness() {
  docker run --rm --network q7net --cap-add NET_ADMIN -v q7-check:/work -e PGPASSWORD=q7 -e Q7_S3_PORT=9000 \
    -e AWS_ENDPOINT_URL=http://q7-minio:9000 -e AWS_ENDPOINT=http://q7-minio:9000 -e AWS_ALLOW_HTTP=true \
    -e AWS_ACCESS_KEY_ID=minioadmin -e AWS_SECRET_ACCESS_KEY=minioadmin -e AWS_REGION=us-east-1 q7-harness "$@"
}
out=s3://q7check/q7 catalog=postgresql://postgres@q7-pg:5432/lake
until docker exec q7-pg pg_isready -q -h 127.0.0.1 -U postgres -d lake; do sleep 1; done
docker exec q7-pg psql -q -U postgres -d lake -c "create extension pg_stat_statements" \
  -c "create role q7probe login password 'probe' in role pg_read_all_stats"
harness python -c "import pyarrow.fs as f; f.S3FileSystem(endpoint_override='http://q7-minio:9000', allow_bucket_creation=True).create_dir('q7check')"
harness python seed.py generate --prereg preregistration.toml --out "$out" --work /work/generated --memory 2GB --scale-factor "$sf" 2>/dev/null
harness sh -c "mkdir -p /work/lake && cd /work/lake && python -c \"import metalake; metalake.init('$catalog', '$out/warehouse').close()\""
harness python seed.py load --prereg preregistration.toml --out "$out" --catalog "$catalog" 2>/dev/null

docker run --rm --network q7net -v q7-check:/work -v /var/run/docker.sock:/var/run/docker.sock \
  -e PGPASSWORD=q7 -e Q7_PROBE_PASSWORD=probe -e Q7_S3_PORT=9000 -e AWS_ENDPOINT_URL=http://q7-minio:9000 \
  -e AWS_ENDPOINT=http://q7-minio:9000 -e AWS_ALLOW_HTTP=true -e AWS_ACCESS_KEY_ID=minioadmin \
  -e AWS_SECRET_ACCESS_KEY=minioadmin -e AWS_REGION=us-east-1 q7-harness \
  python director.py --prereg preregistration.toml --log /work/q7.jsonl --runs /work/runs --work /work --volume q7-check:/work \
    --network q7net --out "$out" --catalog "$catalog" --role postgres --probe postgresql://q7probe@q7-pg:5432/lake \
    --memory-limit 2G --trial --pairs 1 ${queries:+--only "$queries"}
