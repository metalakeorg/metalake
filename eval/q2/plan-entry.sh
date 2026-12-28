#!/bin/sh
set -eu
pg=${Q2_PG_PORT:-5432}
s3=${Q2_S3_PORT:-443}
nft -f - <<EOF
table inet q2 {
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
status=0
q2-plan "$@" || status=$?
nft -j list counters table inet q2 | python3 -c '
import json, sys
items = json.load(sys.stdin)["nftables"]
print(json.dumps({"counters": {i["counter"]["name"]: i["counter"]["bytes"] for i in items if "counter" in i}}))'
exit $status
