#!/usr/bin/env bash
# Q1's local stand-in for AWS: PostgreSQL 17 with the pre-registration's catalog parameters and the probe's role,
# and MinIO with the bucket the tests create, both on the network q1net, where q1-scan's container finds them as
# q1-pg:5432 and q1-minio:9000. Prints the environment the tests read. `local-up.sh down` removes them.
set -euo pipefail

if [[ "${1:-}" == "down" ]]; then
  docker rm -f q1-pg q1-minio >/dev/null 2>&1 || true
  docker network rm q1net >/dev/null 2>&1 || true
  exit 0
fi

docker rm -f q1-pg q1-minio >/dev/null 2>&1 || true
docker network create q1net >/dev/null 2>&1 || true
docker run -d --name q1-pg --network q1net -p 55432:5432 -e POSTGRES_PASSWORD=q1 -e POSTGRES_DB=lake postgres:17 \
  -c track_commit_timestamp=on -c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.track=top >/dev/null
docker run -d --name q1-minio --network q1net -u 0 -p 59000:9000 -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
  cgr.dev/chainguard/minio:latest server /data >/dev/null

for _ in $(seq 1 60); do
  if docker exec q1-pg pg_isready -U postgres -d lake >/dev/null 2>&1 \
     && curl -fs http://127.0.0.1:59000/minio/health/live >/dev/null; then break; fi
  sleep 1
done
docker exec q1-pg psql -U postgres -d lake -qc "create extension if not exists pg_stat_statements" >/dev/null
# The probe's own role: its statements are left out of what it reads.
docker exec q1-pg psql -U postgres -d lake -qc   "create role q1probe login password 'q1' in role pg_read_all_stats" >/dev/null

cat <<'EOF'
export Q1_CATALOG=postgresql://postgres@127.0.0.1:55432/lake PGPASSWORD=q1
export AWS_ENDPOINT_URL=http://127.0.0.1:59000 AWS_ENDPOINT=http://127.0.0.1:59000 AWS_ALLOW_HTTP=true
export AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin AWS_REGION=us-east-1 Q1_BUCKET=q1-eval
export Q1_PROBE=postgresql://q1probe@127.0.0.1:55432/lake Q1_NETWORK=q1net
EOF
