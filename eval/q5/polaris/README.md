# Q5, case P: Iceberg 1.12.0 RESTCatalog against Polaris 1.9.1

The P side of `eval/q5/preregistration.toml`: one atomic commit of one file to each of k tables, through
`RESTCatalog.commitTransaction` (`POST /v1/{prefix}/transactions/commit`) on Polaris with relational-jdbc on
PostgreSQL. Only metadata is committed; the data files never exist.

```
client/   q5-commit-p.jar: seed, run, check (Java 21, Maven, fat jar)
server/   polaris.env, bootstrap.sh, counters/ (nftables byte counters), local-up.sh, local-down.sh
```

## Build

No local JDK is needed:

```bash
MSYS_NO_PATHCONV=1 docker run --rm -v "$PWD/client:/src" -v q5-m2:/root/.m2 -w /src \
  maven:3.9-eclipse-temurin-21 mvn -q -B package      # -> client/target/q5-commit-p.jar
```

Pinned: iceberg-api/core/aws 1.12.0; AWS SDK BOM 2.54.17, Jackson 2.22.2 and slf4j 2.0.18 (Iceberg 1.12.0's own
pins in `gradle/libs.versions.toml`); postgresql 42.7.14 (Polaris 1.9.1's pin). The SDK modules are s3, sts, kms,
apache-client and url-connection-client; kms is required because `S3FileIOProperties` loads its model classes.

## Client contract

Every command prints one JSON answer as its last stdout line; exit 0 when `ok`, 1 when not, 2 on error with
`{"error": "..."}`. Logs go to stderr.

```
seed  --uri U --warehouse W --credential ID:SECRET --namespace NS --k K
run   --uri U --warehouse W --credential ID:SECRET --namespace NS --k K --warmup W --commits N --out F.jsonl
      [--probe JDBC_URL --probe-password-env ENV --role POLARIS_DB_ROLE] [--counters http://polaris-host:9100/]
      [--stage-threads N]   (32 by default: the k tables are staged at once, P's best case)
check --uri U --warehouse W --credential ID:SECRET --namespace NS --k K --expected N
```

Catalog properties: `uri`, `warehouse`, `credential`, `scope=PRINCIPAL_ROLE:ALL`, `rest.auth.type=oauth2` and
`oauth2-server-uri=<uri>/v1/oauth/tokens` (the values Iceberg would infer, stated to silence its warning),
`io-impl=q5.CountingS3FileIO`; `s3.endpoint` and `s3.path-style-access=true` when `Q5_S3_ENDPOINT` is set;
`client.region` from `AWS_REGION`.

One commit of `run`, in order: probe read, counters read, clock start; per table
`table.newTransaction()` + `newFastAppend().appendFile(file).commit()` (manifest and manifest list to S3), the k
tables at once on a pool of `--stage-threads` threads made before the clock; staging
clock; per table `TableCommit.create(id, tx.startMetadata(), tx.currentMetadata())`; one
`commitTransaction(commits)`; clock stop; counters read; probe read; then every table's `refresh()`. The `DataFile`
objects (path, size, statistics) are built before the clock, as an engine holds its files' statistics before it
commits. A failed commit is written with `ok=false` and its error, never retried. The JSONL line follows the brief,
plus `server_net` (bytes per counter, null without `--counters`) and `s3.other` only when an unclassified S3 call
appears. The `end` line and the answer also carry `warmup_failed`; `ok` requires both counts to be zero, since a
failed warm-up also changes what `check` must find.

The pattern comes from Polaris's own test `multipleDiffsAgainstMultipleTables`
(`integration-tests/src/main/java/org/apache/polaris/service/it/test/PolarisRestCatalogIntegrationBase.java:1421-1457`
at `apache-polaris-1.9.1`): `BaseTransaction.startMetadata()`/`currentMetadata()` (Iceberg 1.12.0
`core/src/main/java/org/apache/iceberg/BaseTransaction.java:111,115`), `TableCommit.create`
(`core/.../catalog/TableCommit.java:54`), `RESTCatalog.commitTransaction(List<TableCommit>)` (`core/.../rest/RESTCatalog.java:301`).

S3 counts are exact HTTP requests, retries included: `q5.S3Counter` is an AWS SDK global execution interceptor
(`software/amazon/awssdk/global/handlers/execution.interceptors`), so it sees the S3 clients that `CountingS3FileIO`
(the `io-impl`, a plain `S3FileIO`) builds for itself, classified by operation name. `CountingS3FileIO` refuses to
start if the interceptor is not packaged.

## Credentials: no vending, ambient AWS credentials on both sides

- **Client.** No `X-Iceberg-Access-Delegation` header is sent; `S3FileIO` uses the environment's AWS credentials
  (the instance role on EC2; `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` locally).
- **Polaris.** The catalog is created with `stsUnavailable: true`. Polaris's own FileIO for the commit is built by
  `LocalIcebergCatalog.loadFileIOForTableLike` (`runtime/service/src/main/java/org/apache/polaris/service/catalog/iceberg/LocalIcebergCatalog.java:3028-3039`),
  twice per table in `doCommit`: a READ+LIST FileIO to refresh (line 2162) and a READ+WRITE+LIST one to write the
  new `metadata.json` (line 2294). Each calls `StorageAccessConfigProvider.getStorageAccessConfig`
  (`.../catalog/io/StorageAccessConfigProvider.java:107-139`), which asks the AWS storage integration; that one
  calls STS `AssumeRole` with a policy scoped to the table's locations (`polaris-core/src/main/java/org/apache/polaris/core/storage/aws/AwsCredentialsStorageIntegration.java:223-261`)
  unless `stsUnavailable` is true (`shouldUseSts`, lines 297-299), in which case no credentials are minted and the
  S3 client falls back to the host's ambient credentials. So by default Polaris does subscope its own metadata
  writes, per table and set of locations, cached by `StorageCredentialCache`.
- `SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION` (`polaris-core/.../config/FeatureConfiguration.java:96-107`) would also
  skip it, but it is documented as test/dev-only and flagged by
  `ProductionReadinessChecks.checkSkipCredentialSubscopingIndirection` (`.../config/ProductionReadinessChecks.java:563`).
  The documented setting for S3 without STS is `stsUnavailable` (`spec/polaris-management-service.yml:1203-1209`);
  it is accepted because `ALLOW_SETTING_S3_ENDPOINTS` defaults to true (`FeatureConfiguration.java:302-310`,
  checked at `PolarisServiceImpl.java:153-163`).
- Consequence for Q5: on AWS, both hosts need IAM roles with access to the bucket prefix; no STS call enters the
  commit path.

## Server

- `server/polaris.env`: `relational-jdbc` on PostgreSQL, `currentSchema=polaris_schema`, realm `POLARIS`,
  `polaris.readiness.ignore-severe-issues=true` (token broker keys generated per process). Datasource URL, user,
  password, `AWS_REGION` (and keys where there is no instance role) are passed with `-e`.
- `server/bootstrap.sh [db|catalog|all]`: `create schema if not exists polaris_schema authorization polaris`
  (Polaris never creates it: `site/content/in-dev/unreleased/admin-tool.md:80-83`,
  `.../metastores/relational-jdbc.md:169-175`); `polaris-admin-tool bootstrap -r REALM -c REALM,ID,SECRET`; then
  the catalog (`INTERNAL`, S3, `default-base-location` and `allowedLocations` `s3://$Q5_BUCKET/$Q5_PREFIX`,
  `stsUnavailable`, endpoint + path style when `Q5_S3_ENDPOINT` is set), `CATALOG_MANAGE_CONTENT` granted to
  `catalog_admin`, and `catalog_admin` assigned to `service_admin` (root's principal role). Secrets come from the
  environment and travel to helper containers by `-e NAME`.
- `server/counters/`: alpine 3.22 + nftables + python3. Run with `--network container:<polaris> --cap-add NET_ADMIN`
  and `Q5_PG_PORT` (5432), `Q5_S3_PORT` (443; 9000 locally). Installs `table inet q5` with `pg_in/pg_out/s3_in/s3_out`
  and serves on 9100 `{"pg_in":bytes,...,"pg_in_packets":n,...}` (IP-level bytes). The port must be reachable
  from the client host (publish 9100 on the Polaris container on AWS).
- Images (pulled 2026-12-11): `apache/polaris:1.9.1` sha256:f2a9a03f4e6ef40045c629bbd0d83d404f638e5900759438f5f4b6711a93d61c,
  `apache/polaris-admin-tool:1.9.1` sha256:813fddcd6e335e31e754d50fd47c3a3fb3e7fbbd20f015556a45990152c57e56,
  `postgres:17` sha256:97fb53376be3e4fb1a8a61421daa69dcc3bf2fa39bda3259f5245f9a455af1a9.

## Local stand-in

```bash
server/local-up.sh      # network q5: q5-postgres, q5-minio (bucket q5-lake), q5-polaris, q5-counters; prints URIs
server/local-down.sh
```

PostgreSQL 17 runs with `pg_stat_statements` preloaded (`track=top`), role `polaris` and probe role `q5probe`
(`pg_read_all_stats`). MinIO's own images are no longer published; as in `.github/workflows/engines.yml`, the
stand-in uses `cgr.dev/chainguard/minio` and `cgr.dev/chainguard/minio-client`. Generated test secrets are written
to `$Q5_STATE` (default `~/.q5-polaris-local.env`, mode 600), outside the repository; `local-down.sh` deletes it.

Running the client inside the network:

```bash
set -a; . ~/.q5-polaris-local.env; set +a
export AWS_REGION=us-east-1 AWS_ACCESS_KEY_ID="$MINIO_USER" AWS_SECRET_ACCESS_KEY="$MINIO_PASSWORD" \
       Q5_S3_ENDPOINT=http://q5-minio:9000 CRED="$Q5_CLIENT_ID:$Q5_CLIENT_SECRET"
p() { MSYS_NO_PATHCONV=1 docker run --rm --network q5 -e AWS_REGION -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
        -e Q5_S3_ENDPOINT -e Q5_PROBE_PASSWORD -e CRED -v "$PWD/client/target:/app:ro" -v "$PWD/out:/out" \
        --entrypoint sh eclipse-temurin:21-jre -c 'exec java -jar /app/q5-commit-p.jar "$@" --credential "$CRED"' q5 "$@"; }
U=http://q5-polaris:8181/api/catalog
p seed  --uri $U --warehouse q5 --namespace bench_k10 --k 10
p run   --uri $U --warehouse q5 --namespace bench_k10 --k 10 --warmup 2 --commits 5 --out /out/k10.jsonl \
        --probe "jdbc:postgresql://q5-postgres:5432/polaris?user=q5probe" --probe-password-env Q5_PROBE_PASSWORD \
        --role polaris --counters http://q5-polaris:9100/
p check --uri $U --warehouse q5 --namespace bench_k10 --k 10 --expected 7
```

## Other facts read at apache-polaris-1.9.1

- `IcebergCatalogHandler.commitTransaction` starts at line 1499; the workspace manager at 1526; the atomic
  `updateEntitiesPropertiesIfNotChanged` at 1626; `// TODO: Retries on failure` at 1629.
- A failed commit maps to 409: `CommitFailedException -> CONFLICT` (`runtime/service/.../exception/IcebergExceptionMapper.java:182`).
- relational-jdbc `max-retries` is unset by default; `DatasourceOperations.withRetries` uses `maxRetries().orElse(1)`
  as the maximum number of attempts (`persistence/relational-jdbc/.../DatasourceOperations.java:519`): one attempt,
  no retry. Kept at that default.

## Open

- The failure path of `run` (a commit answering 409 or 5xx) was not exercised locally.
- The local stand-in runs on Docker Desktop: its latencies (MinIO with fsync on a VM disk) say nothing about AWS.
- `pg_calls` counts statements of the role `polaris` across the whole instance, including any other Polaris
  traffic in the window (none in a single-client block).
