from airflow.dag_processing.dagbag import DagBag
from pathlib import Path
import pytest

DAGS_DIR = Path(__file__).parent.parent / "dags"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_DIR))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}
    assert {"orders_pipeline", "orders_report"} <= set(dagbag.dag_ids)


def test_pipeline_settings(dagbag):
    dag = dagbag.dags["orders_pipeline"]

    assert dag.catchup is False
    assert dag.start_date.date().isoformat() == "2026-11-01"
    assert dag.task_dict["wait_for_files"].mode == "reschedule"


def test_every_task_has_retries_and_timeout(dagbag):
    for dag in dagbag.dags.values():
        for t in dag.tasks:
            assert t.retries == 2, t.task_id
            assert t.execution_timeout is not None, t.task_id
            assert t.on_failure_callback, t.task_id
