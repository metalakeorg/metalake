#!/usr/bin/env bash
# Initializes the testbed stack against the foundation's state bucket, from the account the AWS CLI is signed in to.
#
#   ./init.sh && terraform plan -out=testbed.tfplan && terraform apply testbed.tfplan
#   ...the session...
#   terraform destroy
set -euo pipefail
cd "$(dirname "$0")"

TF=${TERRAFORM:-terraform}
AWS=${AWS_CLI:-aws}
region=${AWS_REGION:-us-east-1}
export MSYS2_ENV_CONV_EXCL='*'
account=$("$AWS" sts get-caller-identity --query Account --output text | tr -d '\r')

cat > backend.hcl <<EOF
bucket       = "metalake-eval-${account}-state"
key          = "testbed/terraform.tfstate"
region       = "${region}"
use_lockfile = true
encrypt      = true
EOF
"$TF" init -input=false -backend-config=backend.hcl
