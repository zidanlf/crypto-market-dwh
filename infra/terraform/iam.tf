# ═══════════════════════════════════════════════════════════════════════
#  Least-Privilege IAM Service Accounts (sa-collector vs sa-dbt)
# ═══════════════════════════════════════════════════════════════════════

resource "google_service_account" "sa_collector" {
  account_id   = "sa-collector"
  display_name = "Crypto DWH Rust Collector (e2-micro)"
  description  = "Loads raw exchange/bot micro-batches into bronze and reads gold calibration table."

  depends_on = [google_project_service.iam]
}

resource "google_service_account" "sa_dbt" {
  account_id   = "sa-dbt"
  display_name = "Crypto DWH dbt Runner (GitHub Actions)"
  description  = "Reads bronze dataset and builds silver & gold datasets via dbt-bigquery."

  depends_on = [google_project_service.iam]
}

# Project-level BigQuery Job User (allows running free batch load jobs & SQL queries)
resource "google_project_iam_member" "collector_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.sa_collector.email}"
}

resource "google_project_iam_member" "dbt_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.sa_dbt.email}"
}

# sa-collector: WRITER on bronze only (+ optional read-only on gold for dynamic_config.json sync)
resource "google_bigquery_dataset_iam_member" "collector_bronze_editor" {
  dataset_id = google_bigquery_dataset.bronze.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.sa_collector.email}"
}

resource "google_bigquery_dataset_iam_member" "collector_gold_viewer" {
  dataset_id = google_bigquery_dataset.gold.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.sa_collector.email}"
}

# sa-dbt: READ-ONLY on bronze, READ/WRITE on silver & gold
resource "google_bigquery_dataset_iam_member" "dbt_bronze_viewer" {
  dataset_id = google_bigquery_dataset.bronze.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.sa_dbt.email}"
}

resource "google_bigquery_dataset_iam_member" "dbt_silver_editor" {
  dataset_id = google_bigquery_dataset.silver.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.sa_dbt.email}"
}

resource "google_bigquery_dataset_iam_member" "dbt_gold_editor" {
  dataset_id = google_bigquery_dataset.gold.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.sa_dbt.email}"
}
