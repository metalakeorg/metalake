#!/usr/bin/env bash
# A local stand-in for case P on one Docker host: PostgreSQL 17, MinIO, Polaris 1.9.1 on relational-jdbc,
# the counters sidecar, and the bootstrap. Everything joins the docker network q5.
# Generated test secrets go to $Q5_STATE (outside the repository), never into a tracked file.
set -euo pipefail
export MSYS_NO_PATHCONV=1

here="$(cd "$(dirname "$0")" && pwd)"
# the docker CLI on Windows takes Windows paths, and MSYS_NO_PATHCONV turns off the automatic rewrite
command -v cygpath >/dev/null 2>&1 && here_d="$(cygpath -m "$here")" || here_d="$here"
NET=q5
PG_IMAGE=postgres:17
MINIO_IMAGE=cgr.dev/chainguard/minio:latest
MC_IMAGE=cgr.dev/chainguard/minio-client:latest
POLARIS_IMAGE=apache/polaris:1.9.1
COUNTERS_IMAGE=q5-counters:local
: "${Q5_STATE:=$HOME/.q5-polaris-local.env}"

rand() { head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n'; }

if [ ! -f "$Q5_STATE" ]; then
  umask 077
  cat > "$Q5_STATE" <<EOF
PG_ADMIN_PASSWORD=$(rand)
POLARIS_DB_PASSWORD=$(rand)
Q5_PROBE_PASSWORD=$(rand)
MINIO_USER=q5$(rand | head -c 8)
MINIO_PASSWORD=$(rand)
Q5_CLIENT_ID=root
Q5_CLIENT_SECRET=$(rand)
EOF
fi
set -a; . "$Q5_STATE"; set +a

docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null

echo "local-up: PostgreSQL 17" >&2
docker run -d --name q5-postgres --network "$NET" -e POSTGRES_PASSWORD="$PG_ADMIN_PASSWORD" -e POSTGRES_DB=polaris \
  "$PG_IMAGE" -c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.track=top \
  -c track_commit_timestamp=on -c max_connections=200 >/dev/null
until docker exec q5-postgres pg_isready -U postgres -d polaris -q; do sleep 1; done
sleep 2
until docker exec q5-postgres pg_isready -U postgres -d polaris -q; do sleep 1; done
docker exec -i -e POLARIS_DB_PASSWORD -e Q5_PROBE_PASSWORD q5-postgres sh -c \
  'psql -U postgres -d polaris -v ON_ERROR_STOP=1 -q -v pw="$POLARIS_DB_PASSWORD" -v probe="$Q5_PROBE_PASSWORD"' <<'SQL'
create extension if not exists pg_stat_statements;
create role polaris login password :'pw';
create role q5probe login password :'probe';
grant pg_read_all_stats to q5probe;
grant connect on database polaris to polaris, q5probe;
SQL

echo "local-up: MinIO and bucket q5-lake" >&2
docker run -d --name q5-minio --network "$NET" -u 0 -e MINIO_ROOT_USER="$MINIO_USER" -e MINIO_ROOT_PASSWORD="$MINIO_PASSWORD" \
  "$MINIO_IMAGE" server /data >/dev/null
until docker run --rm --network "$NET" curlimages/curl:8.24.0 -fs http://q5-minio:9000/minio/health/live >/dev/null 2>&1; do sleep 1; done
# the client image has no shell: the alias travels in MC_HOST_m
MC_HOST_m="http://$MINIO_USER:$MINIO_PASSWORD@q5-minio:9000" \
  docker run --rm -u 0 --network "$NET" -e MC_HOST_m "$MC_IMAGE" mb -p m/q5-lake >/dev/null

export Q5_NET="$NET" PGPASSWORD="$PG_ADMIN_PASSWORD"
export Q5_PG_ADMIN_URL="postgresql://postgres@q5-postgres:5432/polaris" Q5_PG_ROLE=polaris
export QUARKUS_DATASOURCE_JDBC_URL="jdbc:postgresql://q5-postgres:5432/polaris"
export QUARKUS_DATASOURCE_USERNAME=polaris QUARKUS_DATASOURCE_PASSWORD="$POLARIS_DB_PASSWORD"
export AWS_REGION=us-east-1 AWS_ACCESS_KEY_ID="$MINIO_USER" AWS_SECRET_ACCESS_KEY="$MINIO_PASSWORD"
export Q5_POLARIS_URI=http://q5-polaris:8181 Q5_POLARIS_HEALTH=http://q5-polaris:8182/q/health/ready
export Q5_CATALOG=q5 Q5_BUCKET=q5-lake Q5_PREFIX=polaris Q5_S3_ENDPOINT=http://q5-minio:9000
"$here/bootstrap.sh" db

echo "local-up: Polaris 1.9.1" >&2
docker run -d --name q5-polaris --network "$NET" --env-file "$here_d/polaris.env" \
  -e QUARKUS_DATASOURCE_JDBC_URL -e QUARKUS_DATASOURCE_USERNAME -e QUARKUS_DATASOURCE_PASSWORD \
  -e AWS_REGION -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
  "$POLARIS_IMAGE" >/dev/null

echo "local-up: counters sidecar" >&2
docker build -q -t "$COUNTERS_IMAGE" "$here_d/counters" >/dev/null
docker run -d --name q5-counters --network container:q5-polaris --cap-add NET_ADMIN \
  -e Q5_PG_PORT=5432 -e Q5_S3_PORT=9000 "$COUNTERS_IMAGE" >/dev/null

"$here/bootstrap.sh" catalog

cat <<EOF
q5 local stand-in is up (docker network $NET; secrets in $Q5_STATE)
  polaris REST   http://q5-polaris:8181/api/catalog
  warehouse      q5   (s3://q5-lake/polaris, MinIO http://q5-minio:9000)
  credential     \$Q5_CLIENT_ID:\$Q5_CLIENT_SECRET from $Q5_STATE
  counters       http://q5-polaris:9100/
  probe          jdbc:postgresql://q5-postgres:5432/polaris?user=q5probe  (password env Q5_PROBE_PASSWORD, role polaris)
EOF
