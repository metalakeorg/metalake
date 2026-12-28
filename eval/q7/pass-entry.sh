#!/bin/sh
set -eu
nft -f - <<EOF
table inet q7 {
  counter pg_in {}
  counter pg_out {}
  counter s3_in {}
  counter s3_out {}
  chain input {
    type filter hook input priority 0; policy accept;
    tcp sport 5432 counter name pg_in
    tcp sport ${Q7_S3_PORT:-443} counter name s3_in
  }
  chain output {
    type filter hook output priority 0; policy accept;
    tcp dport 5432 counter name pg_out
    tcp dport ${Q7_S3_PORT:-443} counter name s3_out
  }
}
EOF
exec q7-pass "$@"
