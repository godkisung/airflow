from pathlib import Path

from airflow.models.dagbag import DagBag

DAGS = Path(__file__).parents[2] / "dags" / "monitoring"


def test_dag_imports_without_errors():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert bag.import_errors == {}
    assert "pipeline_health" in bag.dags
