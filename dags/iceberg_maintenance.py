"""Daily Iceberg maintenance: compaction, snapshot expiry, orphan-file cleanup."""

from datetime import datetime

from airflow.sdk import dag
from common import DEFAULT_ARGS, spark_task


@dag(schedule="0 3 * * *", start_date=datetime(2026, 11, 1), catchup=False, default_args=DEFAULT_ARGS,
     max_active_runs=1, tags=["maintenance"])
def iceberg_maintenance():
    spark_task("rewrite_expire_remove_orphans", "maintenance")


iceberg_maintenance()
