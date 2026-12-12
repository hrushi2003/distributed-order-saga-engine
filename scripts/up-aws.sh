#!/usr/bin/env bash
# Start the stack on EC2 with secrets loaded from SSM Parameter Store (nothing written to disk).
set -euo pipefail

cd "$(dirname "$0")/.."

# Assign first, then export: with `export X="$(...)"`, a failing aws call would NOT stop the script.
APP_DATABASE_URL="$(aws ssm get-parameter \
  --name /saga/database-url \
  --with-decryption \
  --query Parameter.Value --output text \
  --region ap-southeast-2)"
export APP_DATABASE_URL

docker compose up -d "$@"