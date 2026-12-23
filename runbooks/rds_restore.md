# Runbook: database restore

**Signals:** data was deleted or damaged, RDS is `failed`, or `lakehouse-db-cpu` / `lakehouse-db-connections` point to a database that does not recover.

## CPU or connections high: look before you restore
`select pid, usename, state, now() - query_start as age, left(query, 80) from pg_stat_activity where state <> 'idle' order by age desc`. End one query with `select pg_cancel_backend(<pid>)`.

## Which copy?
| Copy | Loses at most | Use when |
|---|---|---|
| RDS point-in-time | about 5 minutes | within the last 24 hours (the free plan keeps 1 day) |
| Nightly dump in `s3://<bucket>/backups/<date>/` | 24 hours | older damage, or the RDS instance is gone |
| Rebuild from S3 | nothing in the marts | `make init`, then the copy and dbt tasks: Silver in S3 is the source. Reports, login and the run log are lost |

## Point-in-time restore (makes a new instance, never overwrites)
1. Stop writers: `airflow dags pause` for the DAGs, so both databases do not drift.
2. `aws rds restore-db-instance-to-point-in-time --region ap-southeast-1 --source-db-instance-identifier lakehouse --target-db-instance-identifier lakehouse-restore --use-latest-restorable-time --db-instance-class db.t4g.micro --db-subnet-group-name <same> --vpc-security-group-ids <same> --no-publicly-accessible`
3. Compare row counts of `marts.*`, `ops.pipeline_run` and `app.analyses` with the old instance.
4. Point `/lakehouse/prod/PG_HOST` at the new instance and deploy again. Bring Terraform in line (`terraform state rm` / `import`) before the next apply.
5. Delete the copy you do not use the same day: it costs as much as the original.

## From a nightly dump
On the server, into a **new** database first: `create database warehouse_restore`, then `pg_restore --no-owner -d warehouse_restore warehouse.dump` (use the Airflow image as in `scripts/db_dump.sh`). Compare, then rename.

`iceberg_catalog` must be restored together with the tables it points at. If it is older than S3, the newest snapshots are missing: rerun the daily DAG for those dates.

Practised: see docs/PROGRESS.md for the date and the measured time.
