# The testbed's state, beside the foundation's in the state bucket: its own key, so that destroying the testbed
# cannot reach the foundation. init.sh writes backend.hcl from the account it runs in.
terraform {
  backend "s3" {}
}
