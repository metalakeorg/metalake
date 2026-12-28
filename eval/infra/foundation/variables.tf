variable "region" {
  description = "The region of the evaluation: the testbed, its buckets and its catalog are all in it."
  type        = string
  default     = "us-east-1"

  validation {
    condition     = can(regex("^[a-z]{2}-[a-z]+-[0-9]$", var.region))
    error_message = "region is an AWS region, as us-east-1."
  }
}

variable "budget_name" {
  description = "The account's budget for the evaluation, created before this stack and imported into it."
  type        = string
  default     = "metalake-evaluation"
}

variable "budget_limit_usd" {
  description = "The monthly limit of the budget, in US dollars, before credits."
  type        = number
  default     = 100

  validation {
    condition     = var.budget_limit_usd > 0
    error_message = "budget_limit_usd is positive."
  }
}

variable "budget_alert_percents" {
  description = "Percentages of the limit whose actual spend sends an alert."
  type        = list(number)
  default     = [50, 80]
}

variable "budget_email" {
  description = "Where the budget's alerts go. Set in terraform.tfvars, which stays on this machine."
  type        = string

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+$", var.budget_email))
    error_message = "budget_email is an email address."
  }
}
