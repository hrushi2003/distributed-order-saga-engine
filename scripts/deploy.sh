#!/usr/bin/env bash
# Build and restart the stack on EC2, then check that the API is healthy.
set -euo pipefail

cd "$(dirname "$0")/.."

docker compose build --quiet
./scripts/up-aws.sh
curl -fsS --retry 24 --retry-delay 5 --retry-all-errors http://localhost:3000/health
docker image prune -f