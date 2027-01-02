# crypto-market-dwh

Data warehouse for crypto spot market microstructure and trading telemetry built on **Rust**, **BigQuery**, **dbt**, **Terraform**, and **Docker**.

Captures 1-second spot orderflow and trading events into BigQuery (Bronze), transforms and validates them daily with dbt via VM cron (Silver), and produces PnL audits, regime attribution, and bot calibration metrics (Gold).

## Architecture

```text
Exchange Public WS / Bot Logs
        │
        ▼
  collector-rust ──(.jsonl.gz batch load)──▶ BigQuery Bronze (crypto_dwh_bronze)
                                                    │
                                         dbt (VM Cron, 00:05 WIB)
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

- `infra/terraform/` — BigQuery datasets, Bronze table schemas, least-privilege IAM (`sa-collector`, `sa-dbt`), auto-enabled GCP APIs, and optional billing budget alert.
- `collector-rust/` — Low-memory Rust WebSocket collector (`trades`, `books5`, `tickers`) that aggregates 1s ticks into `.jsonl.gz` micro-batches and uploads via BigQuery Free Batch Load.
- `dbt_project/` — BigQuery dbt project (`staging` -> `marts`) with data quality tests and a 1 GB per-query `maximum_bytes_billed` guard.
- `docker-compose.yml` — Pre-configured `e2-micro` deployment with strict RAM (`64m`), CPU (`0.20`), read-only rootfs, and log rotation guards.
- `check_update.sh` — Cron-friendly Git auto-updater with `flock` locking, log capping (`<= 5 MB`), and smart rebuilds via `scripts/build-collector.sh`.
- `scripts/` — VM-native operational scripts:
  - `scripts/build-collector.sh` — Builds `collector-rust` directly on `e2-micro` with latest-only BuildKit caching and low CPU/I/O priority.
  - `scripts/run-dbt.sh` — Runs `dbt deps`, `dbt run`, and `dbt test` in an isolated `.venv` (safe for daily `cron` via `flock`).

## Getting Started

### Prerequisites

- A GCP project (dedicated or shared, with Billing enabled for BigQuery incremental `MERGE` support)
- [Terraform](https://developer.hashicorp.com/terraform/install) `>= 1.6` (or GCP Cloud Shell)
- Target VM (e.g., `e2-micro` with swap enabled) with Docker, Docker Compose, and Python 3 (`python3-venv`)

### 1. Provision GCP Infrastructure

Run from GCP Cloud Shell (or locally with `gcloud auth application-default login`):

```bash
cd infra/terraform
terraform init
terraform plan -var="project_id=<GCP_PROJECT_ID>"
terraform apply -var="project_id=<GCP_PROJECT_ID>"
```

This automatically enables required GCP APIs (`bigquery.googleapis.com`, `iam.googleapis.com` with `disable_on_destroy = false`), creates the `bronze`/`silver`/`gold` datasets and Bronze tables, and provisions two service accounts:
- `sa-collector` — write access to `bronze`, read-only access to `gold`
- `sa-dbt` — read-only access to `bronze`, read/write access to `silver` and `gold`

Optional Terraform variables (`-var` or local `terraform.tfvars`): `region`, `bq_location`, `dataset_prefix`, `enable_budget_alert`, `billing_account_id`, `monthly_budget_amount_usd`.

### 2. Configure Credentials & `.env` on the VM

Create JSON keys for both service accounts (e.g., via `gcloud iam service-accounts keys create`) and place them in `./credentials/` on the VM:

```bash
mkdir -p credentials
# Place sa-collector.json and sa-dbt.json inside ./credentials/

# Collector container runs as distroless nonroot (UID 65532):
chmod 600 credentials/sa-collector.json credentials/sa-dbt.json
sudo chown 65532:65532 credentials/sa-collector.json
```

Create `.env` in the repository root:

```bash
cat <<'EOF' > .env
GCP_PROJECT_ID=<GCP_PROJECT_ID>
BQ_LOCATION=asia-southeast2
BQ_DATASET_PREFIX=crypto_dwh
INST_ID=BTC-USDT
FLUSH_INTERVAL_SECS=900
EOF
```

### 3. Build & Run the Collector on `e2-micro`

Ensure the cache directory exists and is owned by your VM user (once):

```bash
sudo mkdir -p /var/cache/docker-build && sudo chown "$USER:$USER" /var/cache/docker-build
```

Build the image and start the container:

```bash
./scripts/build-collector.sh --up
docker compose logs -f
```

> The first build compiles Rust dependencies from scratch on `e2-micro` and will take several minutes. Subsequent rebuilds reuse the cached dependency layer and finish much faster.

#### Build Cache Management (Latest-Only Policy)

`scripts/build-collector.sh` is designed to keep disk and memory clean on `e2-micro`:

1. **External isolated cache:** BuildKit writes full multi-stage layers (`mode=max`, including compiled Cargo dependencies) to `/var/cache/docker-build/crypto-market-collector` (override via `COLLECTOR_CACHE_DIR`).
2. **Atomic swap (no cache bloat):** Each build reads from the existing cache directory and writes the new cache to `<cache-dir>.new`. Only after a successful build does it delete the old cache and rename `.new` into place—so **only the latest build's cache is ever retained**. If a build fails midway, the previous valid cache remains intact.
3. **Zero idle overhead:** After every build, internal BuildKit cache and dangling images are pruned, and the `cachebuilder` container is stopped (`0 MB` idle RAM).
4. **Co-located bot protection:** Builds run with `nice -n 19 ionice -c3`, `CARGO_BUILD_JOBS=1`, and `lto = "thin"` to minimize peak RAM and CPU contention with live trading bots.

Inspect retained cache size and timestamp anytime:

```bash
du -sh /var/cache/docker-build/* && ls -lh /var/cache/docker-build/
```

To rebuild and redeploy after pulling code updates (or let `check_update.sh` handle it via cron):

```bash
git pull && ./scripts/build-collector.sh --up
```

For automated Git polling via `crontab -e`:

```cron
*/5 * * * * /path/to/crypto-market-dwh/check_update.sh >> /path/to/crypto-market-dwh/update.log 2>&1
```

#### Collector Environment Variables

| Environment Variable | Default | Description |
| :--- | :--- | :--- |
| `EXCHANGE_WS_URL` | `wss://ws.okx.com:8443/ws/v5/public` | Public WebSocket endpoint |
| `INST_ID` | `BTC-USDT` | Spot instrument to subscribe |
| `FLUSH_INTERVAL_SECS` | `900` | Micro-batch flush interval in seconds (min `10`) |
| `OUTPUT_DIR` | `/tmp/market-batches` (Docker) / `data/batches` (local) | Directory for pending `.jsonl.gz` batches |
| `GCP_PROJECT_ID` | *(unset)* | Target GCP project ID for BigQuery batch load (if unset, keeps `.jsonl.gz` locally) |
| `BQ_DATASET_BRONZE` | `crypto_dwh_bronze` | Target Bronze dataset |
| `GOOGLE_APPLICATION_CREDENTIALS` | *(unset)* | Path to `sa-collector` JSON key (if unset, falls back to GCE Metadata Server) |

Successfully loaded `.jsonl.gz` files are deleted automatically; failed uploads remain in `OUTPUT_DIR` and are retried on the next flush or restart.

### 4. Schedule Daily `dbt` Pipeline (VM Cron)

Run once manually to initialize `.venv`, install `dbt-bigquery`, and verify BigQuery connectivity:

```bash
./scripts/run-dbt.sh
```

Then schedule daily execution at **00:05 WIB** via `crontab -e`:

```cron
# If VM timezone is UTC (check with `date`), 17:05 UTC = 00:05 WIB:
5 17 * * * /path/to/crypto-market-dwh/scripts/run-dbt.sh >> /tmp/crypto-market-dwh-dbt.log 2>&1
```

*(If your VM timezone is already `Asia/Jakarta` / WIB, use `5 0 * * *` instead.)*

## Local Validation

```bash
# Rust collector
cd collector-rust && cargo check --all-targets && cargo clippy --all-targets -- -D warnings && cargo test

# Terraform
cd infra/terraform && terraform fmt -check -recursive && terraform validate
```

## Security

- Never commit service account keys (`*.json`), `.env`, `terraform.tfvars`, or `*.tfstate`.
- Keep `sa-collector` and `sa-dbt` credentials separated according to their least-privilege IAM roles.
