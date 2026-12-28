#!/usr/bin/env bash
set -euo pipefail

POLARIS_IMAGE=apache/polaris-admin-tool:1.9.1
PG_IMAGE=postgres:17
CURL_IMAGE=curlimages/curl:8.24.0

: "${Q5_NET:=q5}"
: "${Q5_PG_ROLE:=polaris}"
: "${Q5_REALM:=POLARIS}"
: "${Q5_CATALOG:=q5}"
: "${Q5_POLARIS_URI:=http://polaris:8181}"
: "${Q5_POLARIS_HEALTH:=http://polaris:8182/q/health/ready}"
export Q5_NET Q5_PG_ROLE Q5_REALM Q5_CATALOG Q5_POLARIS_URI Q5_POLARIS_HEALTH

export MSYS_NO_PATHCONV=1

need() { for v in "$@"; do [ -n "${!v:-}" ] || { echo "bootstrap: $v is not set" >&2; exit 2; }; done; }

dcurl() { docker run --rm -i --network "$Q5_NET" -e Q5_CLIENT_ID -e Q5_CLIENT_SECRET -e Q5_REALM -e TOKEN --entrypoint sh "$CURL_IMAGE" -c "$1"; }

db() {
  need Q5_PG_ADMIN_URL PGPASSWORD QUARKUS_DATASOURCE_JDBC_URL QUARKUS_DATASOURCE_USERNAME \
    QUARKUS_DATASOURCE_PASSWORD Q5_CLIENT_ID Q5_CLIENT_SECRET
  echo "bootstrap: schema polaris_schema owned by $Q5_PG_ROLE" >&2
  docker run --rm --network "$Q5_NET" -e PGPASSWORD "$PG_IMAGE" \
    psql "$Q5_PG_ADMIN_URL" -v ON_ERROR_STOP=1 -q \
    -c "create schema if not exists polaris_schema authorization \"$Q5_PG_ROLE\""
  echo "bootstrap: realm $Q5_REALM" >&2
  docker run --rm --network "$Q5_NET" \
    -e POLARIS_PERSISTENCE_TYPE=relational-jdbc \
    -e POLARIS_PERSISTENCE_RELATIONAL_JDBC_DATABASE_TYPE=postgresql \
    -e QUARKUS_DATASOURCE_JDBC_URL -e QUARKUS_DATASOURCE_USERNAME -e QUARKUS_DATASOURCE_PASSWORD \
    -e quarkus.datasource.jdbc.additional-jdbc-properties.currentSchema=polaris_schema \
    -e Q5_REALM -e Q5_CLIENT_ID -e Q5_CLIENT_SECRET \
    --entrypoint sh "$POLARIS_IMAGE" -c \
    'exec java -jar /deployments/polaris-admin-tool.jar bootstrap -r "$Q5_REALM" -c "$Q5_REALM,$Q5_CLIENT_ID,$Q5_CLIENT_SECRET"'
}

wait_polaris() {
  echo "bootstrap: waiting for $Q5_POLARIS_HEALTH" >&2
  for _ in $(seq 1 90); do
    if dcurl "curl -fs '$Q5_POLARIS_HEALTH' >/dev/null" 2>/dev/null; then return 0; fi
    sleep 2
  done
  echo "bootstrap: Polaris not ready" >&2; exit 1
}

catalog() {
  need Q5_CLIENT_ID Q5_CLIENT_SECRET Q5_BUCKET Q5_PREFIX AWS_REGION
  local base="s3://$Q5_BUCKET/$Q5_PREFIX"
  local storage="\"storageType\":\"S3\",\"allowedLocations\":[\"$base/\"],\"region\":\"$AWS_REGION\",\"stsUnavailable\":true"
  if [ -n "${Q5_S3_ENDPOINT:-}" ]; then
    storage="$storage,\"endpoint\":\"$Q5_S3_ENDPOINT\",\"pathStyleAccess\":true"
  fi
  local body="{\"catalog\":{\"name\":\"$Q5_CATALOG\",\"type\":\"INTERNAL\",\"readOnly\":false,\"properties\":{\"default-base-location\":\"$base\"},\"storageConfigInfo\":{$storage}}}"

  TOKEN=$(dcurl "curl -fsS '$Q5_POLARIS_URI/api/catalog/v1/oauth/tokens' -H \"Polaris-Realm: \$Q5_REALM\" \
      --data-urlencode grant_type=client_credentials --data-urlencode \"client_id=\$Q5_CLIENT_ID\" \
      --data-urlencode \"client_secret=\$Q5_CLIENT_SECRET\" --data-urlencode scope=PRINCIPAL_ROLE:ALL" \
    | sed -n 's/.*"access_token" *: *"\([^"]*\)".*/\1/p')
  [ -n "$TOKEN" ] || { echo "bootstrap: no token" >&2; exit 1; }
  export TOKEN
  local api="$Q5_POLARIS_URI/api/management/v1"
  local h='-H "Authorization: Bearer $TOKEN" -H "Polaris-Realm: $Q5_REALM" -H "Content-Type: application/json"'

  echo "bootstrap: catalog $Q5_CATALOG at $base" >&2
  local code
  code=$(printf '%s' "$body" | dcurl "curl -sS -o /dev/stderr -w '%{http_code}' $h -X POST '$api/catalogs' --data-binary @-")
  case "$code" in
    201|200) ;;
    409) echo "bootstrap: catalog exists, kept" >&2 ;;
    *) echo "bootstrap: create catalog answered $code" >&2; exit 1 ;;
  esac

  echo "bootstrap: CATALOG_MANAGE_CONTENT to catalog_admin, catalog_admin to service_admin" >&2
  printf '%s' '{"grant":{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}}' \
    | dcurl "curl -fsS $h -X PUT '$api/catalogs/$Q5_CATALOG/catalog-roles/catalog_admin/grants' --data-binary @-"
  printf '%s' '{"catalogRole":{"name":"catalog_admin"}}' \
    | dcurl "curl -fsS $h -X PUT '$api/principal-roles/service_admin/catalog-roles/$Q5_CATALOG' --data-binary @-"
  echo "bootstrap: done" >&2
}

case "${1:-all}" in
  db) db ;;
  catalog) wait_polaris; catalog ;;
  all) db; wait_polaris; catalog ;;
  *) echo "usage: bootstrap.sh [db|catalog|all]" >&2; exit 2 ;;
esac
