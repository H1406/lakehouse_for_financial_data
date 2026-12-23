#!/usr/bin/env bash
# (Re)create `web_test`: the warehouse schema with its roles and grants but no data. Touches no other database.
# CI: the service container on localhost:5432. Laptop: always inside our own container, never a Postgres on the Mac.
set -euo pipefail
export PGPASSWORD="${POSTGRES_PASSWORD:-postgres}"
if [ -n "${CI:-}" ]; then pg() { "$1" -h localhost -U postgres "${@:2}"; }
else pg() { docker exec -i lakehouse-postgres-1 "$1" -U postgres "${@:2}"; }; fi
pg dropdb --if-exists web_test
pg createdb web_test
# A pg_dump newer than the server (GitHub's runner has 18) writes a setting Postgres 16 does not know.
pg pg_dump --schema-only warehouse | sed '/^SET transaction_timeout/d' | pg psql -q -v ON_ERROR_STOP=1 -d web_test >/dev/null
