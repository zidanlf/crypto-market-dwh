# crypto-market-dwh

Data warehouse for crypto spot market microstructure and trading telemetry built on **Rust**, **BigQuery**, **dbt**, **Terraform**, and **GitHub Actions**.

Captures 1-second spot orderflow and trading events into BigQuery (Bronze), transforms and validates them daily with dbt (Silver), and produces PnL audits, regime attribution, and bot calibration metrics (Gold).

## Architecture

```text
Exchange Public WS / Bot Logs
        │
        ▼
  collector-rust ──(.jsonl.gz batch load)──▶ BigQuery Bronze (crypto_dwh_bronze)
                                                    │
                                       dbt (GitHub Actions, 00:05 WIB)
                                                    ▼
                                             BigQuery Silver (crypto_dwh_silver)
                                                    │
                                                    ▼
                                             BigQuery Gold   (crypto_dwh_gold)
                                                    │
                                     ┌──────────────┴──────────────┐
                                     ▼                             ▼
                            Analytics / BI                  Bot Calibration Sync
```

### Data Model (Medallion)

| Layer | Dataset | Tables / Models | Description |
| :--- | :--- | :--- | :--- |
| **Bronze** | `crypto_dwh_bronze` | `raw_market_ticks_1s`, `raw_market_candles_15m`, `raw_trade_fills`, `raw_bot_events` | Daily-partitioned (`DAY` on `ts`), clustered raw tables with `PHYSICAL` storage billing. Provisioned by Terraform. |
| **Silver** | `crypto_dwh_silver` | `stg_market_ticks_1s`, `stg_trade_fills`, `stg_bot_events` | Incremental deduplicated staging models with rolling 3s sell flow, WIB dates, and USDT-normalized fees. |
| **Gold** | `crypto_dwh_gold` | `gold_bot_calibration`, `gold_daily_pnl_audit`, `gold_regime_attribution` | 7d p99 orderflow & 30d median Garman-Klass volatility baselines, daily maker/taker PnL audit, and regime event counts. |

## Components

- `infra/terraform/` — BigQuery datasets, Bronze table schemas, least-privilege IAM (`sa-collector`, `sa-dbt`), and optional billing budget alert.
- `collector-rust/` — Low-memory Rust WebSocket collector (`trades`, `books5`, `tickers`) that aggregates 1s ticks into `.jsonl.gz` micro-batches (plus multi-stage distroless `Dockerfile`).
- `dbt_project/` — BigQuery dbt project (`staging` -> `marts`) with data quality tests and a 1 GB per-query `maximum_bytes_billed` guard.
- `.github/workflows/` — CI (`cargo check/clippy`, `terraform fmt/validate`, `dbt parse`) and scheduled daily dbt build (`00:05 WIB` / `17:05 UTC`).

## Getting Started

### Prerequisites

- A GCP project with **BigQuery API** and **IAM API** enabled
- [Terraform](https://developer.hashicorp.com/terraform/install) `>= 1.6` and authenticated GCP credentials (`gcloud auth application-default login`)
- Rust toolchain (for building `collector-rust` locally) or Docker

### 1. Provision GCP Infrastructure

```bash
cd infra/terraform
terraform init
terraform plan -var="project_id=<GCP_PROJECT_ID>"
terraform apply -var="project_id=<GCP_PROJECT_ID>"
```

This creates the `bronze`/`silver`/`gold` datasets, Bronze tables, and two service accounts:
- `sa-collector` — write access to `bronze`, read-only access to `gold`
- `sa-dbt` — read-only access to `bronze`, read/write access to `silver` and `gold`

Optional Terraform variables (`-var` or local `terraform.tfvars`): `region`, `bq_location`, `dataset_prefix`, `enable_budget_alert`, `billing_account_id`, `monthly_budget_amount_usd`.

### 2. Configure Daily `dbt` Pipeline

Create a JSON key for `sa-dbt` (or configure Workload Identity Federation) and add these to **GitHub Repository → Settings → Secrets and variables → Actions**:

- **Secrets:** `GCP_PROJECT_ID`, `GCP_SA_KEY_DBT`
- **Variables (optional):** `BQ_LOCATION` (default `asia-southeast2`), `BQ_DATASET_PREFIX` (default `crypto_dwh`)

To run `dbt` locally:

```bash
cd dbt_project
pip install -r requirements.txt
export GCP_PROJECT_ID="<GCP_PROJECT_ID>"
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/sa-dbt.json"
dbt deps --profiles-dir .
dbt run --profiles-dir .
dbt test --profiles-dir .
```

### 3. Build & Run the Collector

```bash
cd collector-rust
cargo build --release
INST_ID=BTC-USDT FLUSH_INTERVAL_SECS=900 GCP_PROJECT_ID=<GCP_PROJECT_ID> \
  ./target/release/crypto-market-collector
```

| Environment Variable | Default | Description |
| :--- | :--- | :--- |
| `EXCHANGE_WS_URL` | `wss://ws.okx.com:8443/ws/v5/public` | Public WebSocket endpoint |
| `INST_ID` | `BTC-USDT` | Spot instrument to subscribe |
| `FLUSH_INTERVAL_SECS` | `900` | Micro-batch flush interval in seconds (min `10`) |
| `OUTPUT_DIR` | `data/batches` | Local directory for `.jsonl.gz` batches |
| `GCP_PROJECT_ID` | *(unset)* | Target GCP project ID for BigQuery upload |
| `BQ_DATASET_BRONZE` | `crypto_dwh_bronze` | Target Bronze dataset |

> **Note:** BigQuery multipart upload in `collector-rust/src/main.rs` is currently a stub; batches are written locally as `.jsonl.gz`.

## Security

- Never commit service account keys (`*.json`), `.env`, `terraform.tfvars`, or `*.tfstate`.
- Keep `sa-collector` and `sa-dbt` credentials separated according to their least-privilege IAM roles.
