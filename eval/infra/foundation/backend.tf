# The state of this stack lives in the state bucket this stack creates. The rest of the configuration (bucket, key,
# region, use_lockfile) is in backend.hcl, which bootstrap.sh writes from the account it runs in, so that no account
# is named in the repository.
terraform {
  backend "s3" {}
}
