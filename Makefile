COMPOSE := docker compose -f infra/docker-compose.yml --env-file .env
AIRFLOW := $(COMPOSE) exec -T airflow
PY := .venv/bin/python

.PHONY: release aws-up aws-down aws-shell stream-session web test-web up up-core down build init backfill stream-start stream-stop dbt-build test test-int lint smoke fixtures browse \
	dashboard fault fault-cleanup triage ask eval perf pii
JAVA_HOME ?= /opt/homebrew/opt/openjdk@17

.env:
	cp .env.example .env && echo "Created .env from .env.example: fill in SEC_USER_AGENT"

build: .env
	$(COMPOSE) --profile stream build

up: .env
	$(COMPOSE) --profile stream up -d

up-core: .env
	$(COMPOSE) up -d

down:
	$(COMPOSE) --profile stream down

init:
	$(COMPOSE) exec -T seaweedfs sh -c "echo 's3.bucket.create -name $(or $(LAKE_BUCKET),lake)' | weed shell" || true
	$(COMPOSE) exec -T postgres sh -c 'psql -v ON_ERROR_STOP=1 -U postgres -d postgres -v airflow_pw="$$AIRFLOW_DB_PASSWORD" -v iceberg_pw="$$ICEBERG_CATALOG_PASSWORD" \
	  -f /docker-entrypoint-initdb.d/sql/databases.sql'
	$(COMPOSE) exec -T postgres sh -c 'psql -v ON_ERROR_STOP=1 -U postgres -d warehouse \
	  -v etl_writer_pw="$$ETL_WRITER_PASSWORD" -v dbt_pw="$$DBT_PASSWORD" -v grafana_ro_pw="$$GRAFANA_RO_PASSWORD" \
	  -v agent_ro_pw="$$AGENT_RO_PASSWORD" -v agent_rw_pw="$$AGENT_RW_PASSWORD" -v pii_admin_pw="$$PII_ADMIN_PASSWORD" -v app_rw_pw="$$APP_RW_PASSWORD" \
	  -f /docker-entrypoint-initdb.d/sql/warehouse.sql'
	$(AIRFLOW) python scripts/init_lake.py
	$(AIRFLOW) airflow pools set spark 1 "one Spark JVM at a time"
	$(AIRFLOW) bash -c "cd dbt && dbt deps && dbt seed --full-refresh"  # seeds are tiny; full refresh handles column changes

fixtures:  ## record real API responses into tests/fixtures (needs SEC_USER_AGENT in .env)
	$(PY) scripts/record_fixtures.py

browse:  ## read-only web GUI over Postgres, Iceberg tables and files
	$(COMPOSE) up -d data-browser
	@echo "open http://localhost:8501"

smoke:  ## Iceberg round trip: PyIceberg create -> Spark append -> PyIceberg read
	$(AIRFLOW) python -m pytest -q tests/integration/test_iceberg_roundtrip.py

backfill:  ## dates use macOS `date -v`; pass START=/END= elsewhere
	$(AIRFLOW) airflow dags unpause backfill_prices
	$(AIRFLOW) airflow dags unpause sec_facts_weekly
	$(AIRFLOW) airflow dags trigger backfill_prices -c '{"start": "$(or $(START),$(shell date -v-5y +%F))", "end": "$(or $(END),$(shell date -v-1d +%F))"}'
	$(AIRFLOW) airflow dags trigger sec_facts_weekly

# ops.watermark (stream, session_until) says a stream is meant to run: the "Stream stalled" alert checks it.
SESSION = $(COMPOSE) exec -T postgres psql -q -U postgres -d warehouse -c "insert into ops.watermark values ('stream', 'session_until', '$(1)') on conflict (source, entity) do update set watermark_value = excluded.watermark_value, updated_at = now()"

stream-start:
	$(call SESSION,infinity)
	$(COMPOSE) --profile stream up -d redpanda producer equity-producer spark-stream

stream-stop:  ## stops only the Spark job (the RAM user); the producer keeps buffering into Redpanda, so no gap
	$(COMPOSE) --profile stream stop spark-stream
	$(call SESSION,-infinity)

dbt-build:
	$(AIRFLOW) bash -c "cd dbt && dbt source freshness; dbt build"

test: lint
	JAVA_HOME=$(JAVA_HOME) $(PY) -m pytest -q tests/unit

test-web:  ## web app tests on a schema-only copy of the local warehouse (needs Postgres and one `make dbt-build`)
	bash scripts/web_test_db.sh && $(PY) -m pytest -q web/tests

web:  ## web app on http://localhost:8000 against the local database (Chrome or Firefox: the cookie is Secure)
	set -a && . ./.env && set +a && PG_HOST=localhost PG_PORT=15432 AGENTS_URL=http://localhost:8090 PYTHONPATH=src:. \
	  $(PY) -m uvicorn web.main:app --port 8000 --reload --reload-dir web

test-int:
	$(AIRFLOW) python -m pytest -q tests/integration

lint:
	.venv/bin/ruff check src spark_jobs dags scripts streaming tests web agents

dashboard:  ## regenerate Grafana dashboard + alert rules, then restart Grafana to load them
	$(PY) scripts/build_dashboard.py && $(COMPOSE) restart grafana

fault:  ## make fault FAULT=api_500|schema_change|duplicate_batch|stream_stop
	python3 scripts/inject_fault.py $(FAULT)

fault-cleanup:
	python3 scripts/inject_fault.py $(FAULT) --cleanup

triage:  ## make triage INCIDENT=<id>
	$(COMPOSE) exec -T agents python -m agents.triage.agent $(INCIDENT)

ask:  ## make ask Q="How volatile was NVDA in fiscal 2023?"
	$(COMPOSE) exec -T agents python -m agents.qa.agent "$(Q)"

perf:  ## Spark tuning benchmark (docs/PERFORMANCE.md); stop the stream first to free RAM
	$(AIRFLOW) bash -c "spark-submit --master local[4] --driver-memory 3g scripts/scale_perf_data.py --copies 10 && scripts/run_perf.sh"

eval:  ## retrieval metrics (no LLM) + QA answers + triage on injected faults (needs DEEPSEEK_API_KEY)
	$(COMPOSE) exec -T agents python -m agents.eval.retrieval_eval
	$(COMPOSE) exec -T agents python -m agents.eval.agent_eval

# ---- AWS (docs/OPERATIONS.md) ----
AWS_ID = $(shell aws ec2 describe-instances --region ap-southeast-1 --filters Name=tag:Name,Values=lakehouse Name=instance-state-name,Values=running,stopped,stopping,pending --query 'Reservations[0].Instances[0].InstanceId' --output text)

release:  ## build HEAD, push to ECR, deploy with smoke test and rollback
	scripts/release.sh

aws-up:  ## start the server (about 2 minutes until the site answers)
	aws ec2 start-instances --region ap-southeast-1 --instance-ids $(AWS_ID) --query 'StartingInstances[].CurrentState.Name' --output text

aws-down:
	aws ec2 stop-instances --region ap-southeast-1 --instance-ids $(AWS_ID) --query 'StoppingInstances[].CurrentState.Name' --output text

aws-shell:  ## a shell on the server; needs AWS's session-manager-plugin, there is no SSH
	aws ssm start-session --region ap-southeast-1 --target $(AWS_ID)

stream-session:  ## make stream-session MINUTES=90 (on the server; agents pause meanwhile)
	aws ssm send-command --region ap-southeast-1 --instance-ids $(AWS_ID) --document-name AWS-RunShellScript --query Command.CommandId --output text \
	  --parameters 'commands=["systemd-run --unit=stream-session bash /opt/lakehouse/current/scripts/stream_session.sh $(or $(MINUTES),90)"]'
