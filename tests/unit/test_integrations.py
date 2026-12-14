from pathlib import Path

from scripts.export_powerbi_data import export_powerbi

from streaming.structured_streaming import TRANSACTION_EVENT_SCHEMA


def test_transaction_stream_schema_contains_business_fields() -> None:
    names = set(TRANSACTION_EVENT_SCHEMA.fieldNames())
    assert {"event_id", "operation", "transaction_id", "account_id", "amount_cents"} <= names


def test_integration_artifacts_exist() -> None:
    paths = [
        Path("airflow/dags/banking_lakehouse_dag.py"),
        Path("compose.kafka.yaml"),
        Path("streaming/kafka_producer.py"),
        Path("streaming/kafka_consumer.py"),
        Path("streaming/structured_streaming.py"),
        Path("notebooks/databricks/01_lakehouse_setup.py"),
        Path("docs/power_bi.md"),
        Path("docs/aws.md"),
    ]
    assert all(path.exists() for path in paths)


def test_powerbi_export_creates_csv_tables(tmp_path: Path) -> None:
    database = Path("data/exports/banking.duckdb")
    if not database.exists():
        return
    counts = export_powerbi(database, tmp_path)
    assert counts["fact_transactions"] > 0
    assert (tmp_path / "fact_transactions.csv").exists()


def test_airflow_dag_imports_and_has_pipeline_dependencies(tmp_path: Path, monkeypatch) -> None:
    from airflow.models import DagBag

    dags = Path("airflow/dags").resolve()
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
    monkeypatch.setenv("AIRFLOW__CORE__DAGS_FOLDER", str(dags))
    bag = DagBag(dag_folder=str(dags), include_examples=False)
    assert bag.import_errors == {}
    dag = bag.dags.get("banking_lakehouse_daily")
    assert dag is not None
    assert dag.task_ids == [
        "generate_synthetic_data",
        "run_lakehouse_pipeline",
        "verify_publication",
    ]
