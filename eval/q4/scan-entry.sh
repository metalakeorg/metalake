#!/bin/sh
# q1-scan inside its own network namespace, with byte counters on the catalog's port and the store's port: in this
# namespace runs nothing else, so the counters hold q1-scan's traffic alone. The probe reads them from outside with
# `docker exec <container> nft -j list table inet q1`.
#
# Q1_PG_PORT and Q1_S3_PORT name the ports (5432 and 443 on AWS; the stand-in's MinIO listens on 9000).
set -eu
pg=${Q1_PG_PORT:-5432}
s3=${Q1_S3_PORT:-443}
nft -f - <<EOF
table inet q1 {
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
exec q1-scan "$@"
