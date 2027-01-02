#!/usr/bin/env bash
# Run daily dbt Silver -> Gold build and tests directly on the VM (designed for cron).
#
# - Uses flock to prevent overlapping runs.
# - Auto-creates .venv and installs dbt-bigquery on first run.
# - Runs at lowest CPU/I/O priority (nice/ionice) to stay gentle on e2-micro.
#
# Usage:
#   ./scripts/run-dbt.sh

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOCK_FILE="/tmp/crypto-market-dwh-dbt.lock"
VENV_DIR="$REPO_ROOT/.venv"
DBT_DIR="$REPO_ROOT/dbt_project"

exec 9>"$LOCK_FILE"
if ! flock -n 9; then
  echo "[$(date -Is)] Another dbt run is already in progress, skipping."
  exit 0
fi

# Load .env if present
if [ -f "$REPO_ROOT/.env" ]; then
  set -a
  # shellcheck disable=SC1091
  source "$REPO_ROOT/.env"
  set +a
fi

: "${GCP_PROJECT_ID:?GCP_PROJECT_ID must be set in .env or environment}"
export BQ_LOCATION="${BQ_LOCATION:-asia-southeast2}"
export BQ_DATASET_PREFIX="${BQ_DATASET_PREFIX:-crypto_dwh}"
export GOOGLE_APPLICATION_CREDENTIALS="${DBT_SA_KEY_PATH:-$REPO_ROOT/credentials/sa-dbt.json}"

if [ ! -f "$GOOGLE_APPLICATION_CREDENTIALS" ]; then
  echo "ERROR: dbt service account key not found at $GOOGLE_APPLICATION_CREDENTIALS" >&2
  exit 1
fi

if [ ! -x "$VENV_DIR/bin/dbt" ]; then
  echo "[$(date -Is)] Creating Python venv and installing dbt-bigquery..."
  python3 -m venv "$VENV_DIR"
  nice -n 19 ionice -c3 "$VENV_DIR/bin/pip" install --quiet --upgrade pip
  nice -n 19 ionice -c3 "$VENV_DIR/bin/pip" install --quiet -r "$DBT_DIR/requirements.txt"
fi

echo "[$(date -Is)] Starting dbt build (project=$GCP_PROJECT_ID, location=$BQ_LOCATION)..."
cd "$DBT_DIR"
nice -n 19 ionice -c3 "$VENV_DIR/bin/dbt" deps --profiles-dir .
nice -n 19 ionice -c3 "$VENV_DIR/bin/dbt" run --profiles-dir .
nice -n 19 ionice -c3 "$VENV_DIR/bin/dbt" test --profiles-dir .
echo "[$(date -Is)] dbt run & test completed successfully."
