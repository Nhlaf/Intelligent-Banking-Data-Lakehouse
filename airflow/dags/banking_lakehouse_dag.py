from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
except ImportError:
    DAG = None
    BashOperator = None


if DAG is not None:
    default_args = {
        "owner": "banking_lakehouse",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    }
    with DAG(
        dag_id="banking_lakehouse_daily",
        description="Synthetic banking lakehouse pipeline",
        default_args=default_args,
        start_date=datetime(2026, 1, 1),
        schedule_interval="0 6 * * *",
        catchup=False,
        max_active_runs=1,
        dagrun_timeout=timedelta(hours=2),
    ) as dag:
        generate = BashOperator(
            task_id="generate_synthetic_data",
            bash_command="python -m scripts.generate_data --profile small --quality-demo",
        )
        bronze_silver_gold = BashOperator(
            task_id="run_lakehouse_pipeline",
            bash_command="python -m scripts.run_pipeline --data-root data",
        )
        verify = BashOperator(
            task_id="verify_publication",
            bash_command="python -m scripts.verify_lakehouse --data-root data",
        )
        generate >> bronze_silver_gold >> verify
