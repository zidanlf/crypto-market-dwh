# crypto-market-dwh

A crypto market & trading telemetry data warehouse for capturing real-time spot orderflow, auditing trade PnL & fees, and generating adaptive strategy calibration metrics. Built with a **Hybrid Rust + Python/`dbt` + BigQuery + Terraform** architecture optimized to run within GCP and GitHub Actions free tiers (~$0/month).

---

## Architecture

```mermaid
flowchart LR
    EX["Exchange Public WS<br/>(trades, books5, tickers)"] --> COL["collector-rust<br/>(GCP e2-micro, ~15 MB RAM)"]
    BOT["Spot Trading Bot<br/>(JSON logs + trade fills)"] --> COL
    COL -->|"Batch Load (.jsonl.gz)"| BRZ[("BigQuery Bronze<br/>PHYSICAL + Daily Partition")]
    GHA["GitHub Actions Cron<br/>(00:05 WIB)"] -->|"dbt run && dbt test"| SLV[("BigQuery Silver<br/>Deduped + 3s Orderflow")]
    BRZ --> SLV
    SLV --> GLD[("BigQuery Gold<br/>PnL Audit, Regime, Calibration")]
    GLD -->|"Looker Studio"| DASH["Analytics Dashboard"]
    GLD -->|"Slow-Loop Sync"| BOT
```

### Medallion Layers
- **Bronze (`crypto_dwh_bronze`)**: `raw_market_ticks_1s`, `raw_market_candles_15m`, `raw_trade_fills`, `raw_bot_events` — daily `DAY` partitioned on `ts`, clustered on `inst_id` / `event_type` / `side`, using `PHYSICAL` storage billing.
- **Silver (`crypto_dwh_silver`)**: Incremental deduplicated staging models (`stg_market_ticks_1s` with rolling 3-second sell flow, `stg_trade_fills` with WIB dates & USDT-equivalent fees, `stg_bot_events`) with `dbt test` quality guards.
- **Gold (`crypto_dwh_gold`)**:
  - `gold_bot_calibration`: 7-day p99 3s orderflow threshold + 30-day median Garman-Klass volatility baseline (hard-clamped for safe slow-loop bot calibration).
  - `gold_daily_pnl_audit`: Daily WIB maker/taker split, volume, and fee reconciliation from official exchange fills.
  - `gold_regime_attribution`: Event & shield counts segmented by market regime.

---

## Repository Structure

```text
crypto-market-dwh/
├── .github/workflows/
│   ├── ci.yml                     # cargo check/clippy, terraform fmt/validate, dbt parse
│   └── dbt_daily.yml              # Daily 00:05 WIB: dbt run && dbt test
├── infra/terraform/
│   ├── versions.tf                # Terraform >= 1.6 & Google provider ~> 6.0
│   ├── variables.tf               # project_id, region, bq_location, budget toggle
│   ├── main.tf                    # BigQuery datasets (PHYSICAL) + partitioned/clustered bronze tables
│   ├── iam.tf                     # Least-privilege sa-collector vs sa-dbt
│   ├── budget.tf                  # Optional $1/month GCP Billing Budget alert
│   └── outputs.tf
├── collector-rust/
│   ├── Cargo.toml
│   ├── Dockerfile                 # Multi-stage distroless image (~25 MB)
│   └── src/main.rs                # Lean WS 1s aggregator + gzip micro-batch uploader stub
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── packages.yml
│   ├── requirements.txt
│   ├── macros/generate_schema_name.sql
│   └── models/
│       ├── staging/               # bronze -> silver
│       └── marts/                 # silver -> gold
├── .gitignore
└── README.md
```

---

## Quick Start & Deployment

### 1. Provision GCP Infrastructure (Terraform)
```bash
cd infra/terraform
terraform init
terraform plan -var="project_id=your-gcp-project-id"
terraform apply -var="project_id=your-gcp-project-id"
```

### 2. Configure GitHub Secrets for Daily `dbt` Cron
Generate a JSON key for `sa-dbt` (or configure Workload Identity Federation) and add to **GitHub Repo → Settings → Secrets and variables → Actions**:
- Secret `GCP_PROJECT_ID`: your GCP project ID
- Secret `GCP_SA_KEY_DBT`: raw JSON key of `sa-dbt`
- *(Optional Variable)* `BQ_LOCATION`: `asia-southeast2`
- *(Optional Variable)* `BQ_DATASET_PREFIX`: `crypto_dwh`

### 3. Run the Rust Collector on `e2-micro`
```bash
cd collector-rust
cargo build --release
INST_ID=BTC-USDT FLUSH_INTERVAL_SECS=900 GCP_PROJECT_ID=your-gcp-project-id \
  ./target/release/crypto-market-collector
```

### Security Rules
- **Never commit** GCP service account JSON keys, `.env`, `terraform.tfvars`, or `terraform.tfstate`.
- `sa-collector` has write access **only** to `bronze` (+ read-only on `gold` for calibration sync).
- `sa-dbt` has read-only access to `bronze` and read/write on `silver` & `gold`.
