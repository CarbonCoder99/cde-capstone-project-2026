"""Structure checks for the Airflow DAG. Skipped automatically where Airflow is not installed
(it is only installed inside the Docker image)."""
from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}, bag.import_errors
    return bag.dags["cdebite_daily"]


def test_dag_has_the_expected_tasks(dag):
    assert {t.task_id for t in dag.tasks} == {
        "extract_postgres", "extract_s3", "extract_gsheets",
        "load_postgres", "load_s3", "load_gsheets",
        "transform_is_due", "dbt_run", "dbt_test",
    }


def test_each_load_waits_for_its_extract_and_dbt_waits_for_all_loads(dag):
    up = lambda tid: dag.get_task(tid).upstream_task_ids  # noqa: E731
    assert up("load_postgres") == {"extract_postgres"}
    assert up("load_s3") == {"extract_s3"}
    assert up("load_gsheets") == {"extract_gsheets"}
    assert up("transform_is_due") == {"load_postgres", "load_s3", "load_gsheets"}
    assert up("dbt_run") == {"transform_is_due"} and up("dbt_test") == {"dbt_run"}


def test_dag_settings_follow_the_best_practices(dag):
    assert dag.catchup is True and dag.max_active_runs == 1
    for task in dag.tasks:
        assert task.retries == 2 and task.retry_exponential_backoff, task.task_id
        assert task.on_failure_callback, task.task_id