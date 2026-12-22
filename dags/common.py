"""Shared DAG settings. DAG files stay thin: task bodies live in src/lakehouse and spark_jobs/."""

import os
from datetime import date, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset

from lakehouse.ops import on_failure_callback

DEFAULT_ARGS = {
    "retries": int(os.getenv("LAKEHOUSE_TASK_RETRIES", "3")),  # fault injection sets 0 to fail fast
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "on_failure_callback": on_failure_callback,
}

SILVER_PRICES = Asset("silver_prices")
SILVER_FACTS = Asset("silver_facts")
SILVER_CRYPTO = Asset("silver_crypto")
MARTS = Asset("marts")


def spark_task(task_id: str, job: str, args: str = "") -> BashOperator:
    """Batch Spark jobs run with spark-submit inside the Airflow container (local mode).

    Pool `spark` has one slot (created by `make init` / deploy.sh): two JVMs do not fit in memory. The timeout
    frees the slot if a job hangs; time spent waiting for the slot does not count.
    """
    return BashOperator(
        task_id=task_id, pool="spark", execution_timeout=timedelta(minutes=30),
        bash_command=f"spark-submit --master 'local[*]' --driver-memory {os.getenv('SPARK_DRIVER_MEMORY', '2g')} "
                     f"/opt/lakehouse/spark_jobs/{job}.py {args}")


# Airflow 3: runs created by `airflow dags trigger` / the UI have NO logical date (ds is None); scheduled runs do.
# Every DAG derives its business date here, so manual runs and backfills work the same way as scheduled ones.
RUN_DATE = "{{ (dag_run.logical_date or dag_run.run_after).strftime('%Y-%m-%d') }}"


def run_date(dag_run) -> date:
    return (dag_run.logical_date or dag_run.run_after).date()
