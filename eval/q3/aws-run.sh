#!/usr/bin/env bash
# Q3's session on AWS, driven from this machine: the testbed up, aws-session.sh on the engine host through SSM, its
# progress followed, its outputs fetched and checked, the catalog host's CPU fetched and the analysis run again with
# it, the testbed down.
#
#   aws-run.sh all [sweeps]     up, watch, down; down runs whatever happens once the testbed exists
#   aws-run.sh up [sweeps]      plan and apply the testbed, launch the session; prints the session's id
#   aws-run.sh watch <session>  follow the session until it ends
#   aws-run.sh down <session>   fetch and check its outputs and the server's CPU, analyze, destroy the testbed
#
# The session runs at HEAD, which must be pushed: the engine host clones it. Everything the session writes is in
# s3://<results bucket>/q3/<session>/ as it is written; this machine keeps a copy in eval/q3/results/<session>/,
# with this script's own log (driver.log). The testbed is Q1's, with RDS Enhanced Monitoring on at 1 s, which Q3's
# pre-registration reads; the hardware is the same. Cloned from Q2's driver, which stays as it ran.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
testbed="$repo/eval/infra/testbed"
TF=${TERRAFORM:-terraform}
AWS=${AWS_CLI:-aws}
export AWS_REGION=${AWS_REGION:-us-east-1} MSYS2_ENV_CONV_EXCL='*' AWS_PAGER=""

log() { echo "[$(date -u +%H:%M:%S)] $*"; }
aws_() { "$AWS" --region "$AWS_REGION" "$@" | tr -d '\r'; }
# Terraform reads the CLI's session (aws login) itself and renews it as it goes. Credentials exported from it last 15
# minutes, less than RDS takes to create: none are exported, and any in the environment are left out.
tf() { (unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN; cd "$testbed"; "$TF" "$@"); }
output() { tf output -raw "$1" | tr -d '\r'; }
state_file() { echo "$here/results/$1/run.json"; }

prepare() {
  local commit
  commit=$(git -C "$repo" rev-parse HEAD)
  git -C "$repo" fetch --quiet origin
  if [[ -z "$(git -C "$repo" branch -r --contains "$commit")" ]]; then
    echo "HEAD ${commit} is not pushed: the engine host could not clone it." >&2; exit 1
  fi
  if [[ -n "$(git -C "$repo" status --porcelain -- eval ':!eval/q1/results' ':!eval/q2/results' ':!eval/q3/results')" ]]; then
    echo "eval/ has changes not committed: the session would not run what is here." >&2; exit 1
  fi
  grep -q '^status = "frozen"' "$here/preregistration.toml" || { echo "the pre-registration is not frozen" >&2; exit 1; }
  echo "$(date -u +%Y%m%dT%H%M%SZ)-${commit:0:8}"
}

up() {
  local session=$1 sweeps=${2:-} commit
  commit=$(git -C "$repo" rev-parse HEAD)
  mkdir -p "$here/results/$session"
  log "session ${session} at ${commit}, sweeps ${sweeps:-as designed}"

  # The harness image, built here from the frozen commit and uploaded before anything costs: the session loads this
  # very archive, checked by its SHA-256.
  log "harness image: build, save, upload"
  docker build -q -t q3-harness "$here" > /dev/null
  local digest bucket image_dir="$here/results/$session/image"
  mkdir -p "$image_dir"
  docker image inspect --format '{{.Id}}' q3-harness | tr -d '\r' > "$image_dir/q3-harness.built-id"
  docker save q3-harness | gzip -1 > "$image_dir/q3-harness.tar.gz"
  digest=$(sha256sum "$image_dir/q3-harness.tar.gz" | cut -d' ' -f1)
  echo "$digest" > "$image_dir/q3-harness.tar.gz.sha256"
  bucket="metalake-eval-$(aws_ sts get-caller-identity --query Account --output text)-results"
  aws_ s3 cp --only-show-errors --recursive "$image_dir" "s3://${bucket}/q3/${session}/image"
  log "image archive sha256 ${digest}, $(du -h "$image_dir/q3-harness.tar.gz" | cut -f1), in s3://${bucket}/q3/${session}/image/"

  log "testbed: init, plan, apply"
  (cd "$testbed" && TERRAFORM="$TF" AWS_CLI="$AWS" ./init.sh >/dev/null)
  tf plan -input=false -no-color -var catalog_monitoring_interval=1 -out=testbed.tfplan | tail -3
  tf apply -input=false -no-color testbed.tfplan | tail -3
  rm -f "$testbed/testbed.tfplan"

  local instance results data host secret
  instance=$(output engine_instance_id); results=$(output results_bucket); data=$(output data_bucket)
  host=$(output catalog_host); secret=$(output catalog_secret_arn)
  printf '{"session": "%s", "commit": "%s", "sweeps": "%s", "instance": "%s", "results_bucket": "%s", "catalog_host": "%s", "started_ms": %s}\n' \
    "$session" "$commit" "$sweeps" "$instance" "$results" "$host" "$(date +%s)000" > "$(state_file "$session")"

  log "engine host ${instance}: waiting for SSM"
  until [[ "$(aws_ ssm describe-instance-information --filters "Key=InstanceIds,Values=${instance}" \
             --query 'InstanceInformationList[0].PingStatus' --output text)" == "Online" ]]; do sleep 15; done

  log "launching the session"
  # The command's parameters in a file, kept with the session's outputs as the record of what was launched.
  local parameters="$here/results/$session/ssm-parameters.json"
  printf '%s\n' \
    'while [ ! -f /var/lib/cloud/instance/engine-ready ]; do sleep 5; done' \
    'rm -rf /mnt/nvme/bootstrap' \
    'git clone --quiet https://github.com/metalakeorg/metalake.git /mnt/nvme/bootstrap' \
    "git -C /mnt/nvme/bootstrap checkout --quiet ${commit}" \
    "AWS_REGION=${AWS_REGION} bash /mnt/nvme/bootstrap/eval/q3/aws-session.sh ${session} ${commit} ${digest} ${data} ${results} ${host} ${secret} ${sweeps}" \
    | python -c 'import json, sys; print(json.dumps({"commands": sys.stdin.read().splitlines(), "executionTimeout": ["21600"]}))' \
    > "$parameters"
  local command_id
  command_id=$(aws_ ssm send-command --instance-ids "$instance" --document-name AWS-RunShellScript \
    --parameters "file://$(cygpath -m "$parameters" 2>/dev/null || echo "$parameters")" --timeout-seconds 600 \
    --output-s3-bucket-name "$results" --output-s3-key-prefix "q3/${session}/ssm" \
    --comment "q3 ${session}" --query Command.CommandId --output text)
  python - "$(state_file "$session")" "$command_id" <<'EOF'
import json, sys
path, command = sys.argv[1], sys.argv[2]
state = json.load(open(path)); state["command_id"] = command
json.dump(state, open(path, "w"))
EOF
  log "SSM command ${command_id}; outputs in s3://${results}/q3/${session}/"
}

field() { python -c 'import json, sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$(state_file "$1")" "$2"; }

watch_() {
  local session=$1 instance command_id results status
  instance=$(field "$session" instance); command_id=$(field "$session" command_id); results=$(field "$session" results_bucket)
  while true; do
    status=$(aws_ ssm get-command-invocation --command-id "$command_id" --instance-id "$instance" \
               --query Status --output text 2>/dev/null || echo Pending)
    log "status ${status} | $(aws_ s3 cp "s3://${results}/q3/${session}/session.log" - 2>/dev/null | tail -1 || true)"
    case "$status" in
      Success) return 0 ;;
      Failed|TimedOut|Cancelled|Cancelling) return 1 ;;
    esac
    sleep 60
  done
}

down() {
  local session=$1 results local_dir missing=()
  # From the session's state when it got that far; from Terraform's outputs when the apply stopped before it.
  results=$(field "$session" results_bucket 2>/dev/null || output results_bucket 2>/dev/null || true)
  local_dir="$here/results/$session"
  log "fetching s3://${results}/q3/${session}/"
  aws_ s3 sync --only-show-errors "s3://${results}/q3/${session}" "$local_dir" || true
  for f in session.log q3.jsonl image/q3-harness.tar.gz image/q3-harness.tar.gz.loaded-sha256 results/q3.json \
           results/q3.md ended.json; do
    [[ -s "$local_dir/$f" ]] || missing+=("$f")
  done
  if ((${#missing[@]})); then log "MISSING locally: ${missing[*]}"; else log "every output fetched and present"; fi

  # The catalog host's CPU, as Enhanced Monitoring sampled it each second of the session, before the testbed goes;
  # then the analysis again, with it: it says whether each ceiling was the server's.
  local host since resource
  host=$(field "$session" catalog_host 2>/dev/null || true); since=$(field "$session" started_ms 2>/dev/null || echo 0)
  resource=$(aws_ rds describe-db-instances --query "DBInstances[?Endpoint.Address=='${host}'].DbiResourceId | [0]" \
               --output text 2>/dev/null || true)
  if [[ -n "$resource" && "$resource" != "None" ]]; then
    log "the catalog's CPU from RDSOSMetrics/${resource}"
    aws_ logs filter-log-events --log-group-name RDSOSMetrics --log-stream-names "$resource" --start-time "$since" \
      --query 'events[].message' --output json \
      | python -c 'import json, sys
for m in json.load(sys.stdin):
    e = json.loads(m)
    print(json.dumps({"at": e["timestamp"], "cpu": e["cpuUtilization"]["total"]}))' > "$local_dir/rds-cpu.jsonl" || true
    log "$(wc -l < "$local_dir/rds-cpu.jsonl") seconds of the catalog's CPU"
    docker run --rm -v "$(cygpath -m "$local_dir" 2>/dev/null || echo "$local_dir"):/s" -w /q3 q3-harness python analyze.py \
      --prereg preregistration.toml --log /s/q3.jsonl --steps /s/steps --results /s/results --rds-cpu /s/rds-cpu.jsonl \
      | tail -20 || log "the analysis with the server's CPU failed"
  else
    log "no catalog found to read its CPU from"
  fi

  log "testbed: destroy"
  tf destroy -input=false -no-color -auto-approve | tail -2
  local left
  left=$(aws_ ec2 describe-instances --filters Name=tag:stack,Values=testbed \
           Name=instance-state-name,Values=pending,running,stopping,stopped --query 'length(Reservations)' --output text)
  log "testbed instances left: ${left}; databases left: $(aws_ rds describe-db-instances --query 'length(DBInstances)' --output text)"
  aws_ s3 cp --only-show-errors "$local_dir/driver.log" "s3://${results}/q3/${session}/driver.log" || true
  ((${#missing[@]} == 0))
}

case "${1:-}" in
  up)
    session=$(prepare); mkdir -p "$here/results/$session"
    exec > >(tee -a "$here/results/$session/driver.log") 2>&1
    up "$session" "${2:-}"; echo "$session" ;;
  watch) watch_ "$2" ;;
  down) exec > >(tee -a "$here/results/$2/driver.log") 2>&1; down "$2" ;;
  all)
    session=$(prepare); mkdir -p "$here/results/$session"
    exec > >(tee -a "$here/results/$session/driver.log") 2>&1
    # From here on the testbed may exist: it is destroyed however this ends, after the outputs are fetched.
    trap 'down "$session" || true' EXIT
    up "$session" "${2:-}"
    watch_ "$session" || log "the session did not succeed: fetching what it wrote and destroying the testbed"
    ;;
  *) sed -n '2,15p' "$0"; exit 2 ;;
esac
