from __future__ import annotations

from datetime import datetime, timedelta
import os
import sys
from pathlib import Path

try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
except ImportError:
    DAG = None
    BashOperator = None


if DAG is not None:
    project_root = Path(__file__).resolve().parents[2]
    python_executable = sys.executable
    java_home = os.getenv("JAVA_HOME", "/usr/local/sdkman/candidates/java/17.0.21.1.2-amzn")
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
            bash_command=(
                f"cd {project_root.as_posix()} && "
                f"JAVA_HOME={java_home} PYSPARK_PYTHON={python_executable} "
                f"PYSPARK_DRIVER_PYTHON={python_executable} "
                f"{python_executable} -m scripts.generate_data --profile small --quality-demo"
            ),
        )
        bronze_silver_gold = BashOperator(
            task_id="run_lakehouse_pipeline",
            bash_command=(
                f"cd {project_root.as_posix()} && "
                f"JAVA_HOME={java_home} PYSPARK_PYTHON={python_executable} "
                f"PYSPARK_DRIVER_PYTHON={python_executable} "
                f"{python_executable} -m scripts.run_pipeline --data-root data"
            ),
        )
        verify = BashOperator(
            task_id="verify_publication",
            bash_command=(
                f"cd {project_root.as_posix()} && "
                f"JAVA_HOME={java_home} "
                f"{python_executable} -m scripts.verify_lakehouse --data-root data"
            ),
        )
        generate >> bronze_silver_gold >> verify
