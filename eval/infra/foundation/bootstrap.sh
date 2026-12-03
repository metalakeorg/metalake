#!/usr/bin/env bash
# Initializes the foundation stack against its own state bucket, from the account the AWS CLI is signed in to.
#
#   ./bootstrap.sh          init (and, on the first run, create the state bucket and move the state into it)
#   terraform plan -out=foundation.tfplan && terraform apply foundation.tfplan
#
# The first run cannot keep its state in a bucket that does not exist yet: it plans and applies with a local state,
# after showing the plan and asking, then moves that state into the bucket it created (init -migrate-state) and
# removes the local copy. Every later run finds the bucket and only initializes.
set -euo pipefail
cd "$(dirname "$0")"

TF=${TERRAFORM:-terraform}
AWS=${AWS_CLI:-aws}
region=${AWS_REGION:-us-east-1}
# Terraform's provider reads the CLI's session (aws login) as environment variables. Git Bash would rewrite a value
# that looks like a path, as a secret key with a slash, on its way to a Windows program: not here.
export MSYS2_ENV_CONV_EXCL='*'
if [[ -z "${AWS_ACCESS_KEY_ID:-}" ]]; then
  eval "$("$AWS" configure export-credentials --format env | tr -d '\r')"
fi
account=$("$AWS" sts get-caller-identity --query Account --output text | tr -d '\r')
state="metalake-eval-${account}-state"

cat > backend.hcl <<EOF
bucket       = "${state}"
key          = "foundation/terraform.tfstate"
region       = "${region}"
use_lockfile = true
encrypt      = true
EOF

if "$AWS" s3api head-bucket --bucket "$state" >/dev/null 2>&1; then
  "$TF" init -input=false -backend-config=backend.hcl
  exit 0
fi

echo "First run: ${state} does not exist. Planning with a local state."
mv backend.tf backend.tf.off
trap 'if [[ -f backend.tf.off ]]; then mv backend.tf.off backend.tf; fi' EXIT
"$TF" init -input=false
"$TF" plan -input=false -out=foundation.tfplan
read -r -p "Apply this plan? (yes/no) " answer
[[ "$answer" == "yes" ]] || { echo "Not applied."; exit 1; }
"$TF" apply -input=false foundation.tfplan
rm -f foundation.tfplan

mv backend.tf.off backend.tf
"$TF" init -input=false -migrate-state -force-copy -backend-config=backend.hcl
rm -f terraform.tfstate terraform.tfstate.backup
echo "State moved into s3://${state}/foundation/terraform.tfstate."
