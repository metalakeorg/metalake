#!/bin/sh
# A client inside its own network namespace, with byte counters on the catalog's port and the store's port: nothing
# else runs in this namespace, so the counters hold the client's traffic alone. q5-commit-m reads them around each
# commit with `nft -j list counters table inet q5`.
#
# Q5_PG_PORT and Q5_S3_PORT name the ports (5432 and 443 on AWS; the stand-in's MinIO listens on 9000).
set -eu
pg=${Q5_PG_PORT:-5432}
s3=${Q5_S3_PORT:-443}
nft -f - <<EOF
table inet q5 {
  counter pg_in {}
  counter pg_out {}
  counter s3_in {}
  counter s3_out {}
  chain input {
    type filter hook input priority 0; policy accept;
    tcp sport $pg counter name pg_in
    tcp sport $s3 counter name s3_in
  }
  chain output {
    type filter hook output priority 0; policy accept;
    tcp dport $pg counter name pg_out
    tcp dport $s3 counter name s3_out
  }
}
EOF
exec "$@"
