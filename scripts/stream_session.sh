#!/usr/bin/env bash
# On the server: run the stream for N minutes, then put everything back. 8 GB cannot hold the stream and the agents
# together, so the agents stop meanwhile and the web app says why. Start it with `make stream-session MINUTES=90`.
set -euo pipefail
MINUTES=${1:?usage: stream_session.sh <minutes>}
set -a; . /opt/lakehouse/.env; set +a
C=(docker compose -f /opt/lakehouse/current/infra/compose.prod.yml --env-file /opt/lakehouse/.env)
session() { docker run --rm -e PGPASSWORD="$POSTGRES_PASSWORD" -e PGSSLMODE=require --entrypoint psql "$REGISTRY/lakehouse/airflow:$SHA" \
  -q -h "$PG_HOST" -U postgres -d warehouse -c "insert into ops.watermark values ('stream', 'session_until', $1) on conflict
  (source, entity) do update set watermark_value = excluded.watermark_value, updated_at = now()"; }
finish() {
  "${C[@]}" --profile stream stop spark-stream equity-producer producer redpanda || true
  sleep 60  # one more copy run picks up the last bars
  "${C[@]}" exec -T airflow airflow dags trigger stream_silver_15m || true
  "${C[@]}" exec -T airflow airflow dags pause -y stream_silver_15m || true
  session "'-infinity'" || true
  "${C[@]}" up -d agents
}
trap finish EXIT
session "(now() + interval '$MINUTES minutes')::text"
"${C[@]}" stop agents
"${C[@]}" --profile stream up -d redpanda producer equity-producer spark-stream
"${C[@]}" exec -T airflow airflow dags unpause -y stream_silver_15m
sleep $((MINUTES * 60))
