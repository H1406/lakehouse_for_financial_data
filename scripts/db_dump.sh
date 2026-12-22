#!/usr/bin/env bash
# Nightly on the server: warehouse + Iceberg catalog -> S3 (kept 14 days by the bucket's lifecycle rule).
# Without the catalog the files in S3 cannot be read as tables. Restore: runbooks/rds_restore.md
set -euo pipefail
set -a; . /opt/lakehouse/.env; set +a
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
for db in warehouse iceberg_catalog; do
  docker run --rm -e PGPASSWORD="$POSTGRES_PASSWORD" -e PGSSLMODE=require --entrypoint pg_dump \
    "$REGISTRY/lakehouse/airflow:$SHA" -Fc -h "$PG_HOST" -U postgres "$db" > "$tmp/$db.dump"
  aws s3 cp --only-show-errors "$tmp/$db.dump" "s3://$LAKE_BUCKET/backups/$(date +%F)/$db.dump"  # only a complete dump
  echo "dumped $db: $(stat -c %s "$tmp/$db.dump") bytes"
done
