#!/usr/bin/env bash
# Q5's session on AWS, driven from this machine: the testbed up with its service host, Polaris started there
# (service-session.sh), aws-session.sh on the engine host, its progress followed, its outputs and Polaris's log
# fetched and checked, the service credential deleted, the testbed down. All through SSM.
#
#   aws-run.sh all [measured]     up, watch, down; down runs whatever happens once the testbed exists
#   aws-run.sh up [measured]      plan and apply the testbed, start Polaris, launch the session; prints its id
#   aws-run.sh watch <session>    follow the session until it ends
#   aws-run.sh down <session>     fetch and check its outputs, delete the credential, destroy the testbed
#
# [measured] runs fewer measured commits per block than the design's, for a pilot: the runner logs it, and the
# pre-registration need not be frozen for it. The session runs at HEAD, which must be pushed: both hosts clone it.
# Everything it writes is in s3://<results bucket>/q5/<session>/ as it is written; this machine keeps a copy in
# eval/q5/results/<session>/, with this script's own log (driver.log). Cloned from Q3's driver, which stays as it ran.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
testbed="$repo/eval/infra/testbed"
TF=${TERRAFORM:-terraform}
AWS=${AWS_CLI:-aws}
export AWS_REGION=${AWS_REGION:-us-east-1} MSYS2_ENV_CONV_EXCL='*' AWS_PAGER=""
PARAMETER=/metalake-eval-q5/polaris-credential
# Both hosts power off after this long, whatever the session does: 12 h, the testbed's most, for a session of about 5.
TFVARS=(-var experiment=q5 -var service_host=true -var "max_lifetime_minutes=${Q5_LIFETIME_MINUTES:-720}")

log() { echo "[$(date -u +%H:%M:%S)] $*"; }
aws_() { "$AWS" --region "$AWS_REGION" "$@" | tr -d '\r'; }
# Terraform reads the CLI's session (aws login) itself and renews it as it goes: none are exported.
tf() { (unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN; cd "$testbed"; "$TF" "$@"); }
output() { tf output -raw "$1" | tr -d '\r'; }
state_file() { echo "$here/results/$1/run.json"; }

prepare() {
  local commit=$1 commit_
  commit_=$(git -C "$repo" rev-parse HEAD)
  git -C "$repo" fetch --quiet origin
  if [[ -z "$(git -C "$repo" branch -r --contains "$commit_")" ]]; then
    echo "HEAD ${commit_} is not pushed: the hosts could not clone it." >&2; exit 1
  fi
  if [[ -n "$(git -C "$repo" status --porcelain -- eval ':!eval/*/results')" ]]; then
    echo "eval/ has changes not committed: the session would not run what is here." >&2; exit 1
  fi
  if [[ -z "$commit" ]] && ! grep -q '^status = "frozen"' "$here/preregistration.toml"; then
    echo "the pre-registration is not frozen: name fewer measured commits for a pilot" >&2; exit 1
  fi
  echo "$(date -u +%Y%m%dT%H%M%SZ)-${commit_:0:8}"
}

# One SSM shell command on a host, its parameters kept with the session's outputs; prints the command's id.
ssm_run() {
  local session=$1 instance=$2 name=$3 timeout=$4 results=$5; shift 5
  local parameters="$here/results/$session/ssm-${name}.json"
  printf '%s\n' "$@" \
    | python -c 'import json, sys; t = sys.argv[1]; print(json.dumps({"commands": sys.stdin.read().splitlines(), "executionTimeout": [t]}))' "$timeout" \
    > "$parameters"
  aws_ ssm send-command --instance-ids "$instance" --document-name AWS-RunShellScript \
    --parameters "file://$(cygpath -m "$parameters" 2>/dev/null || echo "$parameters")" --timeout-seconds 600 \
    --output-s3-bucket-name "$results" --output-s3-key-prefix "q5/${session}/ssm-${name}" \
    --comment "q5 ${session} ${name}" --query Command.CommandId --output text
}

wait_online() {
  until [[ "$(aws_ ssm describe-instance-information --filters "Key=InstanceIds,Values=$1" \
             --query 'InstanceInformationList[0].PingStatus' --output text)" == "Online" ]]; do sleep 15; done
}

wait_command() {
  local command_id=$1 instance=$2 status
  while true; do
    status=$(aws_ ssm get-command-invocation --command-id "$command_id" --instance-id "$instance" \
               --query Status --output text 2>/dev/null || echo Pending)
    case "$status" in
      Success) return 0 ;;
      Failed|TimedOut|Cancelled|Cancelling) log "command ${command_id}: ${status}"; return 1 ;;
    esac
    sleep 20
  done
}

clone() {
  printf '%s\n' 'while [ ! -f /var/lib/cloud/instance/engine-ready ]; do sleep 5; done' \
    'rm -rf /mnt/nvme/bootstrap' \
    'git clone --quiet https://github.com/metalakeorg/metalake.git /mnt/nvme/bootstrap' \
    "git -C /mnt/nvme/bootstrap checkout --quiet $1"
}

up() {
  local session=$1 measured=${2:-} commit
  commit=$(git -C "$repo" rev-parse HEAD)
  mkdir -p "$here/results/$session"
  log "session ${session} at ${commit}, measured commits ${measured:-as designed}"

  log "harness image: build, save, upload"
  docker build -q -t q5-harness "$here" > /dev/null
  local digest bucket image_dir="$here/results/$session/image"
  mkdir -p "$image_dir"
  docker image inspect --format '{{.Id}}' q5-harness | tr -d '\r' > "$image_dir/q5-harness.built-id"
  docker save q5-harness | gzip -1 > "$image_dir/q5-harness.tar.gz"
  digest=$(sha256sum "$image_dir/q5-harness.tar.gz" | cut -d' ' -f1)
  echo "$digest" > "$image_dir/q5-harness.tar.gz.sha256"
  bucket="metalake-eval-$(aws_ sts get-caller-identity --query Account --output text)-results"
  aws_ s3 cp --only-show-errors --recursive "$image_dir" "s3://${bucket}/q5/${session}/image"
  log "image archive sha256 ${digest}, $(du -h "$image_dir/q5-harness.tar.gz" | cut -f1)"

  log "testbed: init, plan, apply"
  (cd "$testbed" && TERRAFORM="$TF" AWS_CLI="$AWS" ./init.sh >/dev/null)
  tf plan -input=false -no-color "${TFVARS[@]}" -out=testbed.tfplan | tail -3
  tf apply -input=false -no-color testbed.tfplan | tail -3
  rm -f "$testbed/testbed.tfplan"

  local engine service service_ip results data host secret
  engine=$(output engine_instance_id); service=$(output service_instance_id); service_ip=$(output service_private_ip)
  results=$(output results_bucket); data=$(output data_bucket)
  host=$(output catalog_host); secret=$(output catalog_secret_arn)
  printf '{"session": "%s", "commit": "%s", "measured": "%s", "instance": "%s", "service": "%s", "results_bucket": "%s"}\n' \
    "$session" "$commit" "$measured" "$engine" "$service" "$results" > "$(state_file "$session")"

  log "service host ${service}: waiting for SSM, then Polaris"
  wait_online "$service"
  local service_command lines
  mapfile -t lines < <(clone "$commit")
  service_command=$(ssm_run "$session" "$service" service 3600 "$results" "${lines[@]}" \
    "AWS_REGION=${AWS_REGION} bash /mnt/nvme/bootstrap/eval/q5/service-session.sh ${session} ${commit} ${data} ${results} ${host} ${secret} ${PARAMETER}")
  wait_command "$service_command" "$service" || { log "Polaris did not start"; return 1; }
  log "Polaris is up at ${service_ip}"

  log "engine host ${engine}: waiting for SSM, then the session"
  wait_online "$engine"
  local command_id
  command_id=$(ssm_run "$session" "$engine" session 43200 "$results" "${lines[@]}" \
    "AWS_REGION=${AWS_REGION} bash /mnt/nvme/bootstrap/eval/q5/aws-session.sh ${session} ${commit} ${digest} ${data} ${results} ${host} ${secret} ${service_ip} ${PARAMETER} ${measured}")
  python - "$(state_file "$session")" "$command_id" <<'EOF'
import json, sys
path, command = sys.argv[1], sys.argv[2]
state = json.load(open(path)); state["command_id"] = command
json.dump(state, open(path, "w"))
EOF
  log "SSM command ${command_id}; outputs in s3://${results}/q5/${session}/"
}

field() { python -c 'import json, sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$(state_file "$1")" "$2"; }

watch_() {
  local session=$1 instance command_id results status
  instance=$(field "$session" instance); command_id=$(field "$session" command_id); results=$(field "$session" results_bucket)
  while true; do
    status=$(aws_ ssm get-command-invocation --command-id "$command_id" --instance-id "$instance" \
               --query Status --output text 2>/dev/null || echo Pending)
    log "status ${status} | $(aws_ s3 cp "s3://${results}/q5/${session}/session.log" - 2>/dev/null | tail -1 || true)"
    case "$status" in
      Success) return 0 ;;
      Failed|TimedOut|Cancelled|Cancelling) return 1 ;;
    esac
    sleep 60
  done
}

down() {
  local session=$1 results service local_dir missing=()
  results=$(field "$session" results_bucket 2>/dev/null || output results_bucket 2>/dev/null || true)
  service=$(field "$session" service 2>/dev/null || output service_instance_id 2>/dev/null || true)
  local_dir="$here/results/$session"
  if [[ -n "$service" && "$service" != "None" ]]; then
    log "Polaris's log from the service host"
    local logs
    logs=$(ssm_run "$session" "$service" logs 600 "$results" \
      "docker logs q5-polaris > /mnt/nvme/q5/service/polaris.log 2>&1 || true" \
      "docker logs q5-counters > /mnt/nvme/q5/service/counters.log 2>&1 || true" \
      "aws s3 sync --region ${AWS_REGION} --only-show-errors /mnt/nvme/q5/service s3://${results}/q5/${session}/service") || true
    [[ -z "$logs" ]] || wait_command "$logs" "$service" || true
  fi
  log "fetching s3://${results}/q5/${session}/"
  aws_ s3 sync --only-show-errors "s3://${results}/q5/${session}" "$local_dir" --exclude "image/*" || true
  for f in session.log q5.jsonl results/q5.json results/q5.md ended.json service/session.log service/polaris.log; do
    [[ -s "$local_dir/$f" ]] || missing+=("$f")
  done
  if ((${#missing[@]})); then log "MISSING locally: ${missing[*]}"; else log "every output fetched and present"; fi

  aws_ ssm delete-parameter --name "$PARAMETER" 2>/dev/null && log "credential ${PARAMETER} deleted" || true
  log "testbed: destroy"
  tf destroy -input=false -no-color -auto-approve "${TFVARS[@]}" | tail -2
  local left
  left=$(aws_ ec2 describe-instances --filters Name=tag:stack,Values=testbed \
           Name=instance-state-name,Values=pending,running,stopping,stopped --query 'length(Reservations)' --output text)
  log "testbed instances left: ${left}; databases left: $(aws_ rds describe-db-instances --query 'length(DBInstances)' --output text)"
  aws_ s3 cp --only-show-errors "$local_dir/driver.log" "s3://${results}/q5/${session}/driver.log" || true
  ((${#missing[@]} == 0))
}

case "${1:-}" in
  up)
    session=$(prepare "${2:-}"); mkdir -p "$here/results/$session"
    exec > >(tee -a "$here/results/$session/driver.log") 2>&1
    up "$session" "${2:-}"; echo "$session" ;;
  watch) watch_ "$2" ;;
  down) exec > >(tee -a "$here/results/$2/driver.log") 2>&1; down "$2" ;;
  all)
    session=$(prepare "${2:-}"); mkdir -p "$here/results/$session"
    exec > >(tee -a "$here/results/$session/driver.log") 2>&1
    # From here on the testbed may exist: it is destroyed however this ends, after the outputs are fetched.
    trap 'down "$session" || true' EXIT
    up "$session" "${2:-}"
    watch_ "$session" || log "the session did not succeed: fetching what it wrote and destroying the testbed"
    ;;
  *) sed -n '2,14p' "$0"; exit 2 ;;
esac
