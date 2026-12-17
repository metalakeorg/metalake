#!/bin/sh
# A client inside its own network namespace, with byte counters on the store's port: nothing else runs in this namespace,
# so the counters hold the client's traffic alone. The runner reads them around each run with `docker exec`.
#
#   client-entry.sh q6-tool serve ...       MetaLake
#   client-entry.sh q6-spark serve ...      Delta Lake and Iceberg
#
# Q6_S3_PORT names the store's port (443 on AWS).
set -eu
nft -f - <<EOF
table inet q6 {
  counter s3_in {}
  counter s3_out {}
  chain input {
    type filter hook input priority 0; policy accept;
    tcp sport ${Q6_S3_PORT:-443} counter name s3_in
  }
  chain output {
    type filter hook output priority 0; policy accept;
    tcp dport ${Q6_S3_PORT:-443} counter name s3_out
  }
}
EOF
exec "$@"
