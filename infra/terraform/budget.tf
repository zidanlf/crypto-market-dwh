# Optional FinOps Guardrail: $1/month Billing Budget Alert.
# Enable by setting enable_budget_alert = true and billing_account_id in terraform.tfvars.

resource "google_project_service" "billingbudgets" {
  count = var.enable_budget_alert && var.billing_account_id != "" ? 1 : 0

  project                    = var.project_id
  service                    = "billingbudgets.googleapis.com"
  disable_dependent_services = false
  disable_on_destroy         = false
}

data "google_project" "current" {
  count      = var.enable_budget_alert && var.billing_account_id != "" ? 1 : 0
  project_id = var.project_id
}

resource "google_billing_budget" "monthly_guard" {
  count = var.enable_budget_alert && var.billing_account_id != "" ? 1 : 0

  billing_account = var.billing_account_id
  display_name    = "crypto-market-dwh-finops-guard"

  depends_on = [google_project_service.billingbudgets]

  budget_filter {
    projects = ["projects/${data.google_project.current[0].number}"]
  }

  amount {
    specified_amount {
      currency_code = "USD"
      units         = var.monthly_budget_amount_usd
    }
  }

  threshold_rules {
    threshold_percent = 0.5
    spend_basis       = "CURRENT_SPEND"
  }

  threshold_rules {
    threshold_percent = 0.9
    spend_basis       = "CURRENT_SPEND"
  }

  threshold_rules {
    threshold_percent = 1.0
    spend_basis       = "CURRENT_SPEND"
  }
}
