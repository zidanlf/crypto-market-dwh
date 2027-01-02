#!/usr/bin/env bash
# Build crypto-market-collector locally on e2-micro with latest-only BuildKit caching.
#
# - Uses an external BuildKit local cache directory with atomic swap so ONLY the
#   latest build cache is retained (no unbounded cache accumulation over time).
# - Runs at lowest CPU/I/O priority (nice/ionice) with CARGO_BUILD_JOBS=1 to avoid
#   disrupting co-located trading bots on 1 GB RAM VMs.
# - Stops the BuildKit container after build (0 MB idle RAM) and prunes internal cache.
#
# Usage:
#   ./scripts/build-collector.sh          # Build image only
#   ./scripts/build-collector.sh --up     # Build image and restart container via compose

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE_TAG="${COLLECTOR_IMAGE:-crypto-market-collector:latest}"
BUILDER="${BUILDX_BUILDER:-cachebuilder}"
CACHE_DIR="${COLLECTOR_CACHE_DIR:-/var/cache/docker-build/crypto-market-collector}"
CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-1}"
RUN_UP=false

if [ "${1:-}" = "--up" ]; then
  RUN_UP=true
fi

mkdir -p "$(dirname "$CACHE_DIR")"

if ! docker buildx inspect "$BUILDER" >/dev/null 2>&1; then
  docker buildx create --name "$BUILDER" --driver docker-container >/dev/null
fi

rm -rf "${CACHE_DIR}.new"

CACHE_FROM_ARGS=()
if [ -d "$CACHE_DIR" ]; then
  CACHE_FROM_ARGS=(--cache-from "type=local,src=$CACHE_DIR")
  echo "==> Reusing latest cache from $CACHE_DIR"
else
  echo "==> No previous cache found at $CACHE_DIR (first build will take longer)"
fi

echo "==> Building $IMAGE_TAG (CARGO_BUILD_JOBS=$CARGO_BUILD_JOBS, low CPU/IO priority)..."
nice -n 19 ionice -c3 docker buildx build \
  --builder "$BUILDER" \
  --load \
  --build-arg "CARGO_BUILD_JOBS=$CARGO_BUILD_JOBS" \
  -t "$IMAGE_TAG" \
  "${CACHE_FROM_ARGS[@]}" \
  --cache-to "type=local,dest=${CACHE_DIR}.new,mode=max" \
  "$REPO_ROOT/collector-rust"

# Atomic swap: replace previous cache with ONLY the latest build cache
rm -rf "$CACHE_DIR"
mv "${CACHE_DIR}.new" "$CACHE_DIR"

# Reclaim internal BuildKit cache, stop builder (0 MB idle RAM), remove dangling images
docker buildx prune --builder "$BUILDER" -af >/dev/null
docker buildx stop "$BUILDER" >/dev/null
docker image prune -f >/dev/null

echo "==> Build complete! Latest cache retained:"
du -sh "$CACHE_DIR"
ls -ld "$CACHE_DIR"

if [ "$RUN_UP" = true ]; then
  echo "==> Starting collector via docker compose..."
  cd "$REPO_ROOT"
  docker compose up -d --no-build
fi
