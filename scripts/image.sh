#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/docker.sh
if [[ $(go env GOOS) != linux ]]; then
  echo "Use a Linux builder for the server image." >&2
  exit 1
fi
docker_local build -f deploy/Dockerfile.binary -t "$IMAGE" bin
