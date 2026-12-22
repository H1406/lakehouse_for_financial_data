# Runbook: disk full

**Signals:** `lakehouse-host-disk` (> 80 % of 50 GB) or `lakehouse-db-storage` (< 4 GB free on RDS).

## Server disk
1. `make aws-shell`, then `df -h /` and `sudo docker system df`.
2. Usual causes, largest first: old images, Airflow logs, container logs, Spark temp files.
   - `sudo docker images` : only the live release and the one before it are needed. `sudo docker image prune -a` removes images no container uses. The rollback release is one of those: it is pulled from ECR again when needed.
   - `sudo du -xh --max-depth=2 /var/lib/docker/volumes | sort -h | tail` : Airflow logs older than 14 days can go.
   - `sudo journalctl --vacuum-size=200M`.
3. Nothing on this disk is the only copy: tables are in S3 and RDS. The certificate volume of Caddy is worth keeping (Let's Encrypt limits reissues).

## Database disk
1. Largest tables: `select relname, pg_size_pretty(pg_total_relation_size(relid)) from pg_catalog.pg_statio_user_tables order by pg_total_relation_size(relid) desc limit 10`.
2. RDS disks grow but never shrink. Raise `allocated_storage` in `infra/aws/database.tf` only after checking for a table that grows by mistake.
