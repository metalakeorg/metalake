#!/usr/bin/env bash
# Removes the local stand-in of local-up.sh: its containers, network and generated secrets.
set -uo pipefail
: "${Q5_STATE:=$HOME/.q5-polaris-local.env}"
docker rm -f q5-counters q5-polaris q5-minio q5-postgres >/dev/null 2>&1
docker network rm q5 >/dev/null 2>&1
rm -f "$Q5_STATE"
echo "local-down: removed q5-counters, q5-polaris, q5-minio, q5-postgres, network q5 and $Q5_STATE" >&2
