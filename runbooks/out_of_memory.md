# Runbook: out of memory

**Signals:** `lakehouse-container-oom` (a container hit its limit) or `lakehouse-host-memory` (> 90 % for 10 min).

## Diagnose
1. `make aws-shell`, then `free -m` and `sudo docker stats --no-stream`.
2. Who was killed: `sudo docker inspect -f '{{.Name}} {{.State.OOMKilled}} {{.RestartCount}}' $(sudo docker ps -aq)` and `sudo dmesg -T | grep -i 'killed process'`.
   - "Memory cgroup out of memory" → one container passed **its own** limit. The server is safe.
   - "Out of memory" without cgroup → the whole server ran out. Worse: find what ran together.
3. What ran at that time: `select dag_id, task_id, started_at, status from ops.pipeline_run where started_at > now() - interval '2 hours' order by 3`.

## Fix
- Airflow killed during a Spark task → only one Spark JVM may run (pool `spark`, 1 slot): `airflow pools list`. Then lower `SPARK_DRIVER_MEMORY` or raise the container's `mem_limit` in `infra/compose.prod.yml`.
- During a stream session → the agents must be stopped. `scripts/stream_session.sh` does that; do not start the stream by hand.
- A killed task leaves a `running` row in `ops.pipeline_run`: that row is a leftover, not a live job. Clear the task in Airflow; every batch task can be rerun safely.
