variable "project_id" {
  description = "GCP Project ID where BigQuery datasets and IAM Service Accounts will be created."
  type        = string
}

variable "region" {
  description = "Default GCP compute/resource region."
  type        = string
  default     = "asia-southeast2"
}

variable "bq_location" {
  description = "BigQuery multi-region or single-region location (keep consistent across bronze/silver/gold)."
  type        = string
  default     = "asia-southeast2"
}

variable "dataset_prefix" {
  description = "Prefix for BigQuery Medallion datasets (e.g. crypto_dwh -> crypto_dwh_bronze)."
  type        = string
  default     = "crypto_dwh"
}

variable "enable_budget_alert" {
  description = "Enable optional $1/month GCP Billing Budget alert."
  type        = bool
  default     = false
}

variable "billing_account_id" {
  description = "GCP Billing Account ID (format: 012345-6789AB-CDEF01). Required only when enable_budget_alert = true."
  type        = string
  default     = ""
}

variable "monthly_budget_amount_usd" {
  description = "Monthly budget alert cap in USD."
  type        = string
  default     = "1"
}
