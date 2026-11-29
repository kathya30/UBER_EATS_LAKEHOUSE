"""
### Uber Eats lakehouse - daily orchestration

1. `run_batch_pipeline`      Databricks job: bronze -> silver (SCD2 MERGE + DQ) -> gold star schema
2. `run_streaming_pipeline`  Databricks job: Auto Loader -> silver events -> gold order SLA
3. `dbt_build`               dbt models **and tests** on top of gold (a failing test fails the DAG run)

Databricks does the heavy lifting; Airflow only schedules, orders, retries and alerts.
"""
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

DATABRICKS_CONN_ID = "databricks_default"
# Names come from airflow/.env; defaults match resources/*.job.yml (bundle dev mode adds a "[dev <you>] " prefix).
BATCH_JOB_NAME = os.getenv("BATCH_JOB_NAME") or "uber_eats_lakehouse_pipeline"
STREAMING_JOB_NAME = os.getenv("STREAMING_JOB_NAME") or "uber_eats_streaming_pipeline"

DBT_BIN = "/home/airflow/dbt_venv/bin/dbt"
DBT_ARGS = "--project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target-path /tmp/dbt_target --log-path /tmp/dbt_logs"

default_args = {
    "owner": "kathya",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="uber_eats_daily_pipeline",
    description="Databricks batch + streaming jobs, then dbt build/test",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="Asia/Kolkata"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["uber-eats", "databricks", "dbt"],
    doc_md=__doc__,
) as dag:

    run_batch_pipeline = DatabricksRunNowOperator(
        task_id="run_batch_pipeline",
        databricks_conn_id=DATABRICKS_CONN_ID,
        job_name=BATCH_JOB_NAME,
    )

    run_streaming_pipeline = DatabricksRunNowOperator(
        task_id="run_streaming_pipeline",
        databricks_conn_id=DATABRICKS_CONN_ID,
        job_name=STREAMING_JOB_NAME,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT_BIN} build {DBT_ARGS}",
        execution_timeout=timedelta(minutes=30),
    )

    run_batch_pipeline >> run_streaming_pipeline >> dbt_build
