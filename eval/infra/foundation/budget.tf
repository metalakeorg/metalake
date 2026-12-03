# The budget created from the CLI on 2026-12-02, now kept as code. Its alerts count the spend before credits: with
# credits counted, the account's net cost stays at 0 and no alert would ever fire.
import {
  to = aws_budgets_budget.evaluation
  id = "${data.aws_caller_identity.current.account_id}:${var.budget_name}"
}

resource "aws_budgets_budget" "evaluation" {
  name         = var.budget_name
  budget_type  = "COST"
  limit_amount = format("%.1f", var.budget_limit_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_types {
    include_credit = false
    include_refund = false
  }

  dynamic "notification" {
    for_each = var.budget_alert_percents
    content {
      comparison_operator        = "GREATER_THAN"
      notification_type          = "ACTUAL"
      threshold                  = notification.value
      threshold_type             = "PERCENTAGE"
      subscriber_email_addresses = [var.budget_email]
    }
  }
}
