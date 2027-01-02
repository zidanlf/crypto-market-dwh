# crypto-market-dwh

Data warehouse for crypto spot market microstructure and trading telemetry built on **Rust**, **BigQuery**, **dbt**, **Terraform**, and **Docker**.

Captures 1-second spot orderflow and trading events into BigQuery (Bronze), transforms and validates them daily with dbt via VM cron (Silver), and produces PnL audits, regime attribution, and slow-loop bot calibration metrics (Gold).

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
| **Gold** | `crypto_dwh_gold` | `gold_bot_calibration`, `gold_daily_pnl_audit`, `gold_regime_attribution` | Rolling 7d orderflow p99 & 30d median Garman-Klass volatility baselines, daily maker/taker PnL audit, and regime event counts. |

### Slow-Loop Calibration Metrics (`gold_bot_calibration`)

| Parameter | Rolling Window | Source | Calculation | Hard Clamp | Default |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `orderflow_min_sell_usdt` | **7 days** | `stg_market_ticks_1s` | `p99` of 3-second rolling taker sell USDT (`sell_usdt_3s > 0`) | `$25,000` – `$200,000` | `$50,000` |
| `v3_vol_target_sigma_15m` | **30 days** | `raw_market_candles_15m` | `p50` (median) of 15-minute Garman-Klass volatility | `0.0020` – `0.0080` | `0.0036` |

## Components

- `infra/terraform/` — BigQuery datasets, Bronze table schemas, least-privilege IAM (`sa-collector`, `sa-dbt`), auto-enabled GCP APIs, and optional billing budget alert.
- `collector-rust/` — Low-memory Rust WebSocket collector (`trades`, `books5`, `tickers`, pinned to `rust:1.96-slim-bookworm`) that aggregates 1s ticks into `.jsonl.gz` micro-batches and uploads via BigQuery Free Batch Load.
- `dbt_project/` — BigQuery dbt project (`staging` -> `marts`) with data quality tests and a 1 GB per-query `maximum_bytes_billed` guard.
- `docker-compose.yml` — Pre-configured `e2-micro` deployment with strict RAM (`64m`), CPU (`0.20`), read-only rootfs, and log rotation guards.
- `check_update.sh` — Cron-friendly Git auto-updater with `flock` locking, log capping (`<= 5 MB`), and smart rebuilds via `scripts/build-collector.sh`.
- `scripts/` — VM-native operational scripts:
  - `scripts/build-collector.sh` — Builds `collector-rust` directly on `e2-micro` with latest-only BuildKit caching and low CPU/I/O priority.
  - `scripts/run-dbt.sh` — Runs `dbt deps`, `dbt run`, and `dbt test` in an isolated `.venv` (safe for daily `cron` via `flock`).

## End-to-End Setup & Deployment

### Prerequisites

- A GCP project (dedicated or shared) with **Billing enabled** (required for BigQuery incremental `MERGE` DML; still stays within BigQuery Always Free tier of 10 GB storage + 1 TB queries/month)
- Access to **GCP Cloud Shell** (recommended for running Terraform with temporary Owner privileges—never store Owner credentials on the production VM)
- Target VM (e.g., GCP `e2-micro` with swap enabled) with **Docker**, **Docker Compose**, **Git**, and **Python 3** (`python3-venv`)

### 1. Prepare GCP Project & Provision BigQuery (Cloud Shell)

Open [Google Cloud Console](https://console.cloud.google.com/), select your project, and launch **Cloud Shell**:

```bash
# Set active project and enable prerequisite APIs (once per project)
gcloud config set project <GCP_PROJECT_ID>
gcloud services enable cloudresourcemanager.googleapis.com iam.googleapis.com --project=<GCP_PROJECT_ID>
```

Install the Terraform binary in Cloud Shell (use `/usr/local/bin/terraform` explicitly to bypass Cloud Shell's default stub wrapper):

```bash
curl -sLo /tmp/tf.zip https://releases.hashicorp.com/terraform/1.9.8/terraform_1.9.8_linux_amd64.zip \
  && sudo unzip -o /tmp/tf.zip -d /usr/local/bin \
  && rm -f /tmp/tf.zip \
  && /usr/local/bin/terraform version
```

Clone the repository and apply Terraform:

```bash
git clone https://github.com/zidanlf/crypto-market-dwh.git
cd crypto-market-dwh/infra/terraform
/usr/local/bin/terraform init
/usr/local/bin/terraform apply -var="project_id=<GCP_PROJECT_ID>"
```

This creates:
- Datasets `crypto_dwh_bronze`, `crypto_dwh_silver`, `crypto_dwh_gold` (`PHYSICAL` storage billing)
- 4 daily-partitioned, clustered Bronze tables (`raw_market_ticks_1s`, `raw_market_candles_15m`, `raw_trade_fills`, `raw_bot_events`)
- Least-privilege service accounts:
  - `sa-collector` — write access to `bronze`, read-only access to `gold`
  - `sa-dbt` — read-only access to `bronze`, read/write access to `silver` and `gold`

Optional Terraform variables (`-var` or local `terraform.tfvars`): `region`, `bq_location`, `dataset_prefix`, `enable_budget_alert`, `billing_account_id`, `monthly_budget_amount_usd`.

### 2. Generate Service Account Keys & Transfer to VM (Cloud Shell)

Still in Cloud Shell, generate both JSON keys and check your VM's name and zone:

```bash
gcloud iam service-accounts keys create ~/sa-collector.json \
  --iam-account="sa-collector@<GCP_PROJECT_ID>.iam.gserviceaccount.com"

gcloud iam service-accounts keys create ~/sa-dbt.json \
  --iam-account="sa-dbt@<GCP_PROJECT_ID>.iam.gserviceaccount.com"

gcloud compute instances list --project=<GCP_PROJECT_ID>
```

Transfer both keys to the VM and delete the temporary copies from Cloud Shell:

```bash
gcloud compute scp ~/sa-collector.json ~/sa-dbt.json <VM_NAME>:/tmp/ \
  --zone=<VM_ZONE> --project=<GCP_PROJECT_ID>
rm -f ~/sa-collector.json ~/sa-dbt.json
```

### 3. Clone, Configure Credentials & `.env` (VM)

SSH into your VM and clone the repository:

```bash
git clone git@github.com:zidanlf/crypto-market-dwh.git
cd crypto-market-dwh
```

Move keys into `./credentials/` and set permissions (**important:** run `chmod 600` before changing `sa-collector.json` ownership to UID `65532`, which is the distroless `nonroot` user inside the collector container):

```bash
mkdir -p credentials
mv /tmp/sa-collector.json /tmp/sa-dbt.json credentials/
chmod 600 credentials/sa-collector.json credentials/sa-dbt.json
sudo chown 65532:65532 credentials/sa-collector.json
```

Create `.env` (start with `FLUSH_INTERVAL_SECS=60` to verify ingestion within 1 minute):

```bash
printf '%s\n' \
  'GCP_PROJECT_ID=<GCP_PROJECT_ID>' \
  'BQ_LOCATION=asia-southeast2' \
  'BQ_DATASET_PREFIX=crypto_dwh' \
  'INST_ID=BTC-USDT' \
  'FLUSH_INTERVAL_SECS=60' > .env
```

### 4. Build & Deploy the Collector on `e2-micro` (VM)

Prepare the external BuildKit cache directory (once):

```bash
sudo mkdir -p /var/cache/docker-build && sudo chown "$USER:$USER" /var/cache/docker-build
```

Build the image and start the container:

```bash
./scripts/build-collector.sh --up
docker compose logs -f
```

> The initial Rust build on `e2-micro` takes several minutes because it runs at low priority (`nice -n 19 ionice -c3`, `CARGO_BUILD_JOBS=1`, `lto = "thin"`) to avoid disturbing co-located bots. Subsequent rebuilds reuse the cached dependency layer and finish much faster.

#### Build Cache Management (Latest-Only Policy)

`scripts/build-collector.sh` prevents unbounded Docker cache growth on `e2-micro`:

1. **Isolated external cache:** BuildKit writes multi-stage layers (`mode=max`, including compiled Cargo dependencies) to `/var/cache/docker-build/crypto-market-collector` (overridable via `COLLECTOR_CACHE_DIR`).
2. **Atomic swap:** Each build reads from the existing cache directory and writes the new cache to `<cache-dir>.new`. Only after a successful build does it delete the old directory and move `.new` into place—retaining **only the latest build cache**. If a build fails, the previous valid cache remains intact.
3. **Zero idle overhead:** After each build, internal BuildKit cache and dangling images are pruned, and the `cachebuilder` container is stopped (`0 MB` idle RAM).
4. **Pinned builder image:** `collector-rust/Dockerfile` pins `rust:1.96-slim-bookworm` so rolling upstream tags do not unexpectedly invalidate Cargo caches.

Inspect cache size and last-modified timestamp anytime:

```bash
du -sh /var/cache/docker-build/* && ls -lh /var/cache/docker-build/
```

### 5. Verify Ingestion in BigQuery & Switch to Production Interval

1. Confirm `BigQuery batch load succeeded` appears in `docker compose logs --tail 30`.
2. In **BigQuery Studio**, verify rows are landing in Bronze:
   ```sql
   SELECT COUNT(*) AS total_rows, MIN(ts) AS first_ts, MAX(ts) AS last_ts
   FROM `<GCP_PROJECT_ID>.crypto_dwh_bronze.raw_market_ticks_1s`;
   ```
3. Once verified, switch `FLUSH_INTERVAL_SECS` from `60` to `900` (15 minutes) and recreate the container without rebuilding:
   ```bash
   sed -i 's/FLUSH_INTERVAL_SECS=60/FLUSH_INTERVAL_SECS=900/' .env
   docker compose up -d --no-build
   ```

### 6. Run & Schedule Daily `dbt` + Auto-Updater (VM)

Run `dbt` manually once to initialize `.venv`, install `dbt-bigquery`, and build Silver & Gold tables:

```bash
./scripts/run-dbt.sh
```

> If `python3 -m venv` reports missing `ensurepip`, install it once with `sudo apt-get update && sudo apt-get install -y python3-venv` (or `python3.12-venv`), then re-run `./scripts/run-dbt.sh`.

Schedule daily `dbt` builds (**00:05 WIB**) and optional Git auto-updates via `crontab -e`:

```cron
# Daily dbt Silver -> Gold build at 00:05 WIB (17:05 UTC when VM timezone is UTC; check with `date`)
5 17 * * * /path/to/crypto-market-dwh/scripts/run-dbt.sh >> /path/to/crypto-market-dwh/dbt.log 2>&1

# Optional: poll GitHub main every 5 minutes and smart-rebuild only when collector-rust/ changes
*/5 * * * * /path/to/crypto-market-dwh/check_update.sh >> /path/to/crypto-market-dwh/update.log 2>&1
```

*(If your VM timezone is already `Asia/Jakarta` / WIB, change `5 17` to `5 0`.)*

## Collector Environment Variables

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

## Local Validation

```bash
# Rust collector
cd collector-rust && cargo check --all-targets && cargo clippy --all-targets -- -D warnings && cargo test

# Terraform
cd infra/terraform && terraform fmt -check -recursive && terraform validate
```

## Security

- Never commit service account keys (`*.json`), `.env`, `terraform.tfvars`, or `*.tfstate`.
- Run Terraform only from Cloud Shell or a trusted admin workstation—never place GCP Owner credentials on the production VM.
- Keep `sa-collector` and `sa-dbt` credentials separated according to their least-privilege IAM roles.
