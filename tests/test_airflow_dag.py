"""DAG integrity tests. Skipped automatically where Airflow is not installed (CI has a dedicated job)."""
import os

import pytest

pytest.importorskip("airflow.models")
from airflow.models import DagBag  # noqa: E402

DAG_DIR = os.path.join(os.path.dirname(__file__), "..", "orchestration", "dags")


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=DAG_DIR, include_examples=False)


def test_dag_imports_cleanly(dagbag):
    assert dagbag.import_errors == {}


def test_pipeline_structure(dagbag):
    dag = dagbag.dags.get("uber_eats_daily_pipeline")
    assert dag is not None
    assert [t.task_id for t in dag.topological_sort()] == ["run_batch_pipeline", "run_streaming_pipeline", "dbt_build"]
    assert dag.catchup is False and dag.max_active_runs == 1


def test_jobs_are_referenced_by_name_and_dbt_runs_tests(dagbag):
    dag = dagbag.dags.get("uber_eats_daily_pipeline")
    assert dag.get_task("run_batch_pipeline").json["job_name"]
    assert dag.get_task("run_streaming_pipeline").json["job_name"]
    assert " build " in dag.get_task("dbt_build").bash_command  # `build` = run + test


def test_default_args_have_retries(dagbag):
    dag = dagbag.dags.get("uber_eats_daily_pipeline")
    assert all(t.retries >= 1 for t in dag.tasks)
