locals {
  bronze_dataset_id = "${var.dataset_prefix}_bronze"
  silver_dataset_id = "${var.dataset_prefix}_silver"
  gold_dataset_id   = "${var.dataset_prefix}_gold"

  common_labels = {
    project     = "crypto-market-dwh"
    managed_by  = "terraform"
    cost_center = "finops-free-tier"
  }
}

# ═══════════════════════════════════════════════════════════════════════
#  Required GCP APIs (never disabled on destroy to protect shared projects)
# ═══════════════════════════════════════════════════════════════════════

resource "google_project_service" "bigquery" {
  project                    = var.project_id
  service                    = "bigquery.googleapis.com"
  disable_dependent_services = false
  disable_on_destroy         = false
}

resource "google_project_service" "iam" {
  project                    = var.project_id
  service                    = "iam.googleapis.com"
  disable_dependent_services = false
  disable_on_destroy         = false
}

# ═══════════════════════════════════════════════════════════════════════
#  BigQuery Medallion Datasets (Physical Storage Billing for 3-4x compression)
# ═══════════════════════════════════════════════════════════════════════

resource "google_bigquery_dataset" "bronze" {
  dataset_id            = local.bronze_dataset_id
  friendly_name         = "Crypto Market DWH — Bronze (Raw)"
  description           = "Raw exchange market ticks, candles, fills, and trading bot event logs loaded via free batch jobs."
  location              = var.bq_location
  storage_billing_model = "PHYSICAL"
  labels                = merge(local.common_labels, { layer = "bronze" })

  depends_on = [google_project_service.bigquery]
}

resource "google_bigquery_dataset" "silver" {
  dataset_id            = local.silver_dataset_id
  friendly_name         = "Crypto Market DWH — Silver (Staging)"
  description           = "Deduplicated, typed, and stitched order lifecycle & orderflow tables built by dbt."
  location              = var.bq_location
  storage_billing_model = "PHYSICAL"
  labels                = merge(local.common_labels, { layer = "silver" })

  depends_on = [google_project_service.bigquery]
}

resource "google_bigquery_dataset" "gold" {
  dataset_id            = local.gold_dataset_id
  friendly_name         = "Crypto Market DWH — Gold (Marts)"
  description           = "Business-ready PnL audits, regime attribution, and rolling bot calibration tables."
  location              = var.bq_location
  storage_billing_model = "PHYSICAL"
  labels                = merge(local.common_labels, { layer = "gold" })

  depends_on = [google_project_service.bigquery]
}

# ═══════════════════════════════════════════════════════════════════════
#  Bronze Tables (Daily Partitioned + Clustered for minimal bytes scanned)
# ═══════════════════════════════════════════════════════════════════════

resource "google_bigquery_table" "raw_market_ticks_1s" {
  dataset_id          = google_bigquery_dataset.bronze.dataset_id
  table_id            = "raw_market_ticks_1s"
  description         = "1-second aggregated exchange trades, top-5 bid/ask depth, and last price for Orderflow Shield calibration."
  deletion_protection = false
  labels              = merge(local.common_labels, { layer = "bronze", source = "exchange_ws" })

  time_partitioning {
    type  = "DAY"
    field = "ts"
  }

  clustering = ["inst_id"]

  schema = jsonencode([
    { name = "ts", type = "TIMESTAMP", mode = "REQUIRED", description = "1-second bucket UTC timestamp" },
    { name = "inst_id", type = "STRING", mode = "REQUIRED", description = "Spot instrument ID (e.g. BTC-USDT)" },
    { name = "last_price", type = "FLOAT64", mode = "NULLABLE", description = "Last traded price in bucket" },
    { name = "buy_vol_1s", type = "FLOAT64", mode = "NULLABLE", description = "Taker buy base volume in 1s" },
    { name = "sell_vol_1s", type = "FLOAT64", mode = "NULLABLE", description = "Taker sell base volume in 1s" },
    { name = "sell_usdt_1s", type = "FLOAT64", mode = "NULLABLE", description = "Taker sell quote volume (USDT) in 1s" },
    { name = "trade_count_1s", type = "INT64", mode = "NULLABLE", description = "Number of trades observed in 1s" },
    { name = "bid_top5_qty", type = "FLOAT64", mode = "NULLABLE", description = "Sum of top-5 bid book size (base)" },
    { name = "ask_top5_qty", type = "FLOAT64", mode = "NULLABLE", description = "Sum of top-5 ask book size (base)" },
    { name = "ingested_at", type = "TIMESTAMP", mode = "REQUIRED", description = "Collector batch ingestion timestamp (UTC)" }
  ])
}

resource "google_bigquery_table" "raw_market_candles_15m" {
  dataset_id          = google_bigquery_dataset.bronze.dataset_id
  table_id            = "raw_market_candles_15m"
  description         = "Confirmed 15-minute OHLCV candles for HAR-RV volatility and walk-forward parity checks."
  deletion_protection = false
  labels              = merge(local.common_labels, { layer = "bronze", source = "exchange_rest" })

  time_partitioning {
    type  = "DAY"
    field = "ts"
  }

  clustering = ["inst_id"]

  schema = jsonencode([
    { name = "ts", type = "TIMESTAMP", mode = "REQUIRED", description = "Candle open timestamp (UTC)" },
    { name = "inst_id", type = "STRING", mode = "REQUIRED", description = "Spot instrument ID" },
    { name = "open", type = "FLOAT64", mode = "REQUIRED" },
    { name = "high", type = "FLOAT64", mode = "REQUIRED" },
    { name = "low", type = "FLOAT64", mode = "REQUIRED" },
    { name = "close", type = "FLOAT64", mode = "REQUIRED" },
    { name = "quote_vol", type = "FLOAT64", mode = "NULLABLE", description = "Quote currency volume (USDT)" },
    { name = "ingested_at", type = "TIMESTAMP", mode = "REQUIRED" }
  ])
}

resource "google_bigquery_table" "raw_trade_fills" {
  dataset_id          = google_bigquery_dataset.bronze.dataset_id
  table_id            = "raw_trade_fills"
  description         = "Official exchange trade fills for independent fee and realized PnL reconciliation."
  deletion_protection = false
  labels              = merge(local.common_labels, { layer = "bronze", source = "exchange_rest" })

  time_partitioning {
    type  = "DAY"
    field = "ts"
  }

  clustering = ["inst_id", "side"]

  schema = jsonencode([
    { name = "ts", type = "TIMESTAMP", mode = "REQUIRED", description = "Fill execution timestamp (UTC)" },
    { name = "inst_id", type = "STRING", mode = "REQUIRED" },
    { name = "trade_id", type = "STRING", mode = "REQUIRED" },
    { name = "ord_id", type = "STRING", mode = "REQUIRED" },
    { name = "cl_ord_id", type = "STRING", mode = "NULLABLE" },
    { name = "side", type = "STRING", mode = "REQUIRED", description = "buy or sell" },
    { name = "fill_px", type = "FLOAT64", mode = "REQUIRED" },
    { name = "fill_sz", type = "FLOAT64", mode = "REQUIRED" },
    { name = "fee", type = "FLOAT64", mode = "NULLABLE" },
    { name = "fee_ccy", type = "STRING", mode = "NULLABLE" },
    { name = "exec_type", type = "STRING", mode = "NULLABLE", description = "M (maker) or T (taker)" },
    { name = "ingested_at", type = "TIMESTAMP", mode = "REQUIRED" }
  ])
}

resource "google_bigquery_table" "raw_bot_events" {
  dataset_id          = google_bigquery_dataset.bronze.dataset_id
  table_id            = "raw_bot_events"
  description         = "Structured JSON events tailed from trading bot logs (shield triggers, regime shifts, fills)."
  deletion_protection = false
  labels              = merge(local.common_labels, { layer = "bronze", source = "bot_logs" })

  time_partitioning {
    type  = "DAY"
    field = "ts"
  }

  clustering = ["inst_id", "event_type"]

  schema = jsonencode([
    { name = "ts", type = "TIMESTAMP", mode = "REQUIRED", description = "Log event timestamp (UTC)" },
    { name = "inst_id", type = "STRING", mode = "REQUIRED" },
    { name = "level", type = "STRING", mode = "NULLABLE" },
    { name = "target", type = "STRING", mode = "NULLABLE" },
    { name = "event_type", type = "STRING", mode = "REQUIRED", description = "Normalized event category" },
    { name = "regime", type = "STRING", mode = "NULLABLE" },
    { name = "risk_score", type = "FLOAT64", mode = "NULLABLE" },
    { name = "price", type = "FLOAT64", mode = "NULLABLE" },
    { name = "btc_exposure_pct", type = "FLOAT64", mode = "NULLABLE" },
    { name = "per_order_usdt", type = "FLOAT64", mode = "NULLABLE" },
    { name = "message", type = "STRING", mode = "NULLABLE" },
    { name = "raw_fields_json", type = "STRING", mode = "NULLABLE" },
    { name = "ingested_at", type = "TIMESTAMP", mode = "REQUIRED" }
  ])
}
