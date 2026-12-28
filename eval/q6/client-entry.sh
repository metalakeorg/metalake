#!/bin/sh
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
