# A session's testbed: the network, the catalog (RDS for PostgreSQL) and the engine host (EC2), created when a
# session starts and destroyed when it ends. The buckets are the foundation's: read here, never created or destroyed.

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      project    = "metalake-eval"
      stack      = "testbed"
      experiment = var.experiment
      managed_by = "terraform"
    }
  }
}

data "aws_caller_identity" "current" {}

data "terraform_remote_state" "foundation" {
  backend = "s3"
  config = {
    bucket = "metalake-eval-${data.aws_caller_identity.current.account_id}-state"
    key    = "foundation/terraform.tfstate"
    region = var.region
  }
}

locals {
  name           = "metalake-eval-${var.experiment}"
  data_bucket    = data.terraform_remote_state.foundation.outputs.data_bucket
  results_bucket = data.terraform_remote_state.foundation.outputs.results_bucket
}
