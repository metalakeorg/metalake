# The evaluation's permanent ground: the buckets that outlive every testbed, and the budget that watches the
# account. Nothing here is destroyed with a testbed: the buckets refuse destruction (prevent_destroy).

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      project    = "metalake-eval"
      stack      = "foundation"
      managed_by = "terraform"
    }
  }
}

data "aws_caller_identity" "current" {}

locals {
  account = data.aws_caller_identity.current.account_id
  prefix  = "metalake-eval-${local.account}"

  # state: this stack's and the testbed's Terraform state. data: the generated Parquet files, manifests and seeding
  # reports. results: every session's raw log, analysis and figures. Versioned where an overwrite would lose
  # something; data is written once from a seed and can be generated again.
  buckets = {
    state   = { versioned = true }
    data    = { versioned = false }
    results = { versioned = true }
  }
}
