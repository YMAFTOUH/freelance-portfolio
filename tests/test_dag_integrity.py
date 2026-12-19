"""DAG integrity: the DAG imports, and its structure matches the expected pipeline.

Requires Airflow (runs in CI and in the Airflow container); skipped otherwise.
"""

from pathlib import Path

import pytest

pytest.importorskip("airflow")
pytest.importorskip("airflow.providers.apache.spark")

from airflow.models import DagBag  # noqa: E402

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    assert bag.import_errors == {}
    return bag.get_dag("chicago_taxi_pipeline")


def test_dag_configuration(dag):
    assert dag.catchup is True
    assert dag.max_active_runs == 1
    assert dag.schedule_interval == "@monthly"


def test_task_dependencies(dag):
    expected = {
        "extract_trips_to_bronze": {"bronze_to_silver"},
        "load_reference_data": {"silver_to_gold"},
        "bronze_to_silver": {"silver_quality_checks"},
        "silver_quality_checks": {"silver_to_gold"},
        "silver_to_gold": {"publish_gold_to_postgres"},
        "publish_gold_to_postgres": {"create_bi_views"},
        "create_bi_views": set(),
    }
    assert {t.task_id: set(t.downstream_task_ids) for t in dag.tasks} == expected
