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

  buckets = {
    state   = { versioned = true }
    data    = { versioned = false }
    results = { versioned = true }
  }
}
