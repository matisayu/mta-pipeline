"""Airflow runs the Databricks pipeline job each morning and on demand for backfills."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

JOB = "daily_pipeline"
CONNECTION = "databricks_default"
DEFAULTS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=15),
    "email_on_failure": True,
}

with DAG(
    dag_id="mta_daily",
    schedule="0 6 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULTS,
    tags=["mta"],
) as daily:
    DatabricksRunNowOperator(
        task_id="run_pipeline",
        databricks_conn_id=CONNECTION,
        job_name=JOB,
        execution_timeout=timedelta(hours=1),
    )

with DAG(
    dag_id="mta_backfill",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULTS,
    params={
        "start": Param("", type="string", description="first service date, YYYY-MM-DD"),
        "end": Param("", type="string", description="last service date, YYYY-MM-DD"),
    },
    tags=["mta"],
) as backfill:
    DatabricksRunNowOperator(
        task_id="run_pipeline",
        databricks_conn_id=CONNECTION,
        job_name=JOB,
        job_parameters={"start": "{{ params.start }}", "end": "{{ params.end }}"},
        execution_timeout=timedelta(hours=3),
    )
