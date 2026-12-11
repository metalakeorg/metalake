#!/bin/sh
set -eu
pg="${Q5_PG_PORT:-5432}"
s3="${Q5_S3_PORT:-443}"
# a restart starts from zero instead of failing on an existing table
nft delete table inet q5 2>/dev/null || true
nft -f - <<NFT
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
NFT
echo "q5 counters: pg port $pg, s3 port $s3, serving on ${Q5_COUNTERS_PORT:-9100}" >&2
exec python3 /opt/q5/serve.py
