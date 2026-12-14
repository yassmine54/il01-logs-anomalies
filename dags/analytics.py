import os
"""Schedule incremental analytics and Gold publication."""

from datetime import timedelta
import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="il01_analytics",
    description="Process logs and publish Gold indicators",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=os.getenv("RUN_PIPELINE", "0") != "1",
    default_args={
        "owner": "M4",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "pool": "il01_spark"
    },
    tags=["IL01", "analytics", "spark"]
) as dag:

    analytics = BashOperator(
        task_id="process_bronze_silver_gold",
        bash_command=(
            "cd /workspace && "
            "bash scripts/spark_submit.sh "
            "spark/run_analytics.py"
        ),
        execution_timeout=timedelta(minutes=15)
    )

    publish = BashOperator(
        task_id="publish_gold_to_postgres",
        bash_command=(
            "cd /workspace && "
            "bash scripts/spark_submit.sh spark/publish.py"
        ),
        execution_timeout=timedelta(minutes=10)
    )

    analytics >> publish
