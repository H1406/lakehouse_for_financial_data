#!/usr/bin/env bash
# Copy the secrets Terraform cannot generate from the local .env to Parameter Store. Values are never printed.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
for name in DEEPSEEK_API_KEY SEC_USER_AGENT ALERT_WEBHOOK_URL DAILY_LOAD_PING_URL; do
  value=$(grep "^$name=" .env | cut -d= -f2- | sed -E 's/^[[:space:]]+|[[:space:]]+$//g' || true)  # compose trims too
  [ "${#value}" -gt 1 ] || { echo "$name: not set in .env, skipped"; continue; }
  f=$(mktemp); printf '%s' "$value" > "$f"  # via a file: arguments are visible in the process list
  aws ssm put-parameter --region ap-southeast-1 --name "/lakehouse/prod/$name" --type SecureString --overwrite \
    --value "file://$f" >/dev/null && echo "$name: stored"; rm -f "$f"
done
