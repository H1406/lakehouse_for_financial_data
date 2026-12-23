#!/usr/bin/env bash
# Runs on the server as root: deploy.sh <commit sha>. Fetches secrets, pulls images, prepares the database, starts the
# containers and smoke-tests them. If anything fails, the previous release is started again and the exit code is 1.
set -euo pipefail
SHA=${1:?usage: deploy.sh <sha>}
ROOT=/opt/lakehouse
export AWS_REGION AWS_PAGER=""
AWS_REGION=$(curl -s -H "X-aws-ec2-metadata-token: $(curl -s -X PUT http://169.254.169.254/latest/api/token \
  -H 'X-aws-ec2-metadata-token-ttl-seconds: 60')" http://169.254.169.254/latest/meta-data/placement/region)
exec 9>"$ROOT/deploy.lock"; flock -n 9 || { echo "another deploy is running"; exit 1; }
PREV=$(basename "$(readlink "$ROOT/current" 2>/dev/null || true)")

write_env() { # Parameter Store -> root-only .env. Single quotes: neither the shell nor compose expands a value.
  ( umask 077
    aws ssm get-parameters-by-path --path /lakehouse/prod --with-decryption --recursive --output json |
      jq -r --arg q "'" '.Parameters[] | "\(.Name | split("/") | last)=\($q)\(.Value)\($q)"' > "$ROOT/.env.new"
    echo "SHA='$1'" >> "$ROOT/.env.new" )
  mv "$ROOT/.env.new" "$ROOT/.env"
}
compose() { docker compose -f "$ROOT/releases/$1/infra/compose.prod.yml" --env-file "$ROOT/.env" "${@:2}"; }
retry() { for _ in $(seq "$1"); do "${@:2}" && return; sleep 5; done; echo "FAILED: ${*:2}"; return 1; }
inside() { compose "$SHA" exec -T airflow curl -fsS -m 5 -o /dev/null "$1" 2>/dev/null; }

db_setup() ( # idempotent; psql comes from the Airflow image
  set -a; . "$ROOT/.env"; set +a
  psql() { docker run --rm -e PGPASSWORD="$POSTGRES_PASSWORD" -e PGSSLMODE=require -v "$ROOT/releases/$SHA/infra/postgres/init/sql:/sql:ro" \
    --entrypoint psql "$REGISTRY/lakehouse/airflow:$SHA" -q -v ON_ERROR_STOP=1 -h "$PG_HOST" -U postgres "$@"; }
  psql -d postgres -v airflow_pw="$AIRFLOW_DB_PASSWORD" -v iceberg_pw="$ICEBERG_CATALOG_PASSWORD" -f /sql/databases.sql
  psql -d warehouse -v etl_writer_pw="$ETL_WRITER_PASSWORD" -v dbt_pw="$DBT_PASSWORD" -v grafana_ro_pw="$GRAFANA_RO_PASSWORD" \
    -v agent_ro_pw="$AGENT_RO_PASSWORD" -v agent_rw_pw="$AGENT_RW_PASSWORD" -v pii_admin_pw="$PII_ADMIN_PASSWORD" \
    -v app_rw_pw="$APP_RW_PASSWORD" -f /sql/warehouse.sql
)

smoke() {
  retry 24 inside http://iceberg-rest:8181/v1/config || return 1
  retry 48 inside http://localhost:8080/airflow/api/v2/monitor/health || return 1
  retry 24 inside http://agents:8090/health || return 1
  retry 24 inside http://grafana:3000/grafana/api/health || return 1
  retry 24 inside http://data-browser:8501/ || return 1
  local ip; ip=$(. "$ROOT/.env"; echo "$PUBLIC_IP")
  # Through caddy, as a visitor: the app answers, its database works, and Airflow is closed without a login.
  retry 12 curl -fsSk -m 5 -o /dev/null "https://$ip/readyz" || return 1
  [ "$(curl -sk -m 5 -o /dev/null -w '%{http_code}' "https://$ip/airflow/")" = 303 ] || { echo "FAILED: /airflow is not protected"; return 1; }
}

deploy() {
  compose "$SHA" pull -q || return 1
  db_setup || return 1
  compose "$SHA" up -d --remove-orphans || return 1
  smoke || return 1
  compose "$SHA" exec -T airflow python scripts/init_lake.py >/dev/null || return 1
  compose "$SHA" exec -T airflow airflow pools set spark 1 "one Spark JVM at a time" >/dev/null || return 1
  local dag; for dag in prices_eod_daily sec_facts_weekly backfill_prices dbt_build fact_sheets iceberg_maintenance; do
    retry 12 compose "$SHA" exec -T airflow airflow dags unpause -y "$dag" >/dev/null || return 1
  done
}

write_env "$SHA"
if ! deploy; then
  compose "$SHA" ps -a --format 'table {{.Service}}\t{{.Status}}' || true
  for s in $(compose "$SHA" ps -a --services --status restarting --status exited); do compose "$SHA" logs --tail 25 --no-color "$s" 2>&1 | cut -c1-220; done || true
  [ -n "$PREV" ] || { echo "deploy of $SHA failed and there is no previous release"; exit 1; }
  echo "ROLLBACK: $SHA failed, starting $PREV again"
  FAILED=$SHA SHA=$PREV
  write_env "$SHA"
  compose "$SHA" up -d --remove-orphans && smoke && echo "ROLLBACK OK: $PREV is live, $FAILED is not"
  exit 1
fi
ln -sfn "$ROOT/releases/$SHA" "$ROOT/current"
install -m 644 "$ROOT/current/scripts/host.cron" /etc/cron.d/lakehouse
bash "$ROOT/current/scripts/host_watch.sh"
# Keep this release and the one to roll back to.
docker images --format '{{.Repository}}:{{.Tag}}' | grep /lakehouse/ | grep -v -e "$SHA" -e "${PREV:-none}" | xargs -r docker rmi >/dev/null 2>&1 || true
echo "DEPLOYED $SHA (previous: ${PREV:-none})"
