output "bronze_dataset_id" {
  value = google_bigquery_dataset.bronze.dataset_id
}

output "silver_dataset_id" {
  value = google_bigquery_dataset.silver.dataset_id
}

output "gold_dataset_id" {
  value = google_bigquery_dataset.gold.dataset_id
}

output "sa_collector_email" {
  value = google_service_account.sa_collector.email
}

output "sa_dbt_email" {
  value = google_service_account.sa_dbt.email
}
