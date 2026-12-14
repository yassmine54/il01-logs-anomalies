import os
"""Generate incident reports and maintain Hudi tables."""

from datetime import timedelta
import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="il01_daily",
    description="Daily reporting, compaction and cleaning",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule="10 0 * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=os.getenv("RUN_PIPELINE", "0") != "1",
    default_args={
        "owner": "M4",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "pool": "il01_spark"
    },
    tags=["IL01", "maintenance", "hudi"]
) as dag:

    report = BashOperator(
        task_id="generate_incident_report",
        bash_command=(
            "cd /workspace && "
            "bash scripts/spark_submit.sh "
            'spark/report.py --date "$REPORT_DATE"'
        ),
        env={
            "REPORT_DATE": (
                "{{ dag_run.conf.get('report_date') or "
                "data_interval_end.in_timezone('UTC')"
                ".subtract(days=1).to_date_string() }}"
            )
        },
        append_env=True
    )

    compact = BashOperator(
        task_id="compact_silver",
        bash_command=(
            "cd /workspace && "
            "bash scripts/spark_submit.sh "
            "lake/maintenance.py compact"
        )
    )

    purge = BashOperator(
        task_id="clean_hudi_files",
        bash_command=(
            "cd /workspace && "
            "bash scripts/spark_submit.sh "
            "lake/maintenance.py purge --hours 48"
        )
    )

    report >> compact >> purge
