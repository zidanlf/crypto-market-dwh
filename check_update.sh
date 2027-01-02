#!/usr/bin/env bash
# Auto-updater for crypto-market-dwh on e2-micro (designed for cron).
#
# - Uses flock to prevent overlapping builds when cron runs during a slow Rust compile.
# - Caps update.log / dbt.log at <= 5 MB.
# - Rebuilds collector-rust ONLY when collector-rust/ changed (or image is missing),
#   using scripts/build-collector.sh (latest-only BuildKit cache with atomic swap).
# - Keeps the existing container running if a build fails.

set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
IMAGE_NAME="${COLLECTOR_IMAGE:-crypto-market-collector:latest}"
LOCK_FILE="/tmp/crypto-market-dwh-update.lock"

exec 9>"$LOCK_FILE"
if ! flock -n 9; then
    echo "[$(date -Is)] Update sudah berjalan, skip."
    exit 0
fi

cd "$REPO_DIR" || { echo "Folder repositori tidak ditemukan!"; exit 1; }

# Auto-cleanup log e2-micro: batasi update.log & dbt.log <= 5 MB
for LOG_FILE in "$REPO_DIR/update.log" "$REPO_DIR/dbt.log"; do
    if [ -f "$LOG_FILE" ] && [ "$(stat -c %s "$LOG_FILE" 2>/dev/null || echo 0)" -gt 5242880 ]; then
        tail -n 1000 "$LOG_FILE" > "${LOG_FILE}.tmp" && mv "${LOG_FILE}.tmp" "$LOG_FILE"
    fi
done

# Ambil informasi terbaru dari GitHub tanpa merge
git fetch origin main

LOCAL="$(git rev-parse HEAD)"
REMOTE="$(git rev-parse origin/main)"

if [ "$LOCAL" != "$REMOTE" ]; then
    echo "[$(date -Is)] Perubahan terdeteksi ($LOCAL -> $REMOTE). Memulai update otomatis..."
    CHANGED_FILES="$(git diff --name-only "$LOCAL" "$REMOTE")"

    if ! git pull --ff-only origin main; then
        echo "[$(date -Is)] ERROR: git pull gagal!"
        exit 1
    fi

    NEED_BUILD=false
    if echo "$CHANGED_FILES" | grep -q '^collector-rust/' || ! docker image inspect "$IMAGE_NAME" >/dev/null 2>&1; then
        NEED_BUILD=true
    fi

    if [ "$NEED_BUILD" = true ]; then
        echo "[$(date -Is)] Rebuild collector-rust dengan latest-only BuildKit cache..."
        if ! "$REPO_DIR/scripts/build-collector.sh" --up; then
            echo "[$(date -Is)] ERROR: Build Docker gagal! Container lama tetap dipertahankan."
            exit 1
        fi
    elif echo "$CHANGED_FILES" | grep -q '^docker-compose\.yml$'; then
        echo "[$(date -Is)] Update konfigurasi docker-compose.yml (tanpa rebuild image)..."
        docker compose up -d --no-build
    else
        echo "[$(date -Is)] Tidak ada perubahan pada collector-rust, skip Docker rebuild."
    fi

    if echo "$CHANGED_FILES" | grep -q '^dbt_project/requirements\.txt$' && [ -x "$REPO_DIR/.venv/bin/pip" ]; then
        echo "[$(date -Is)] Memperbarui dependency Python dbt..."
        nice -n 19 ionice -c3 "$REPO_DIR/.venv/bin/pip" install --quiet -r "$REPO_DIR/dbt_project/requirements.txt"
    fi

    echo "[$(date -Is)] Sukses! crypto-market-dwh sudah diperbarui ke $(git rev-parse --short HEAD)."
else
    echo "[$(date -Is)] Mulus. Tidak ada perubahan di GitHub."
fi
