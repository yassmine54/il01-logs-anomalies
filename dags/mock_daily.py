from datetime import datetime, timezone
from airflow import DAG
from airflow.operators.bash import BashOperator
with DAG('il01_mock_daily', start_date=datetime(2026,12,1,tzinfo=timezone.utc),schedule=None,catchup=False,max_active_runs=1) as dag:
    report=BashOperator(task_id='report',bash_command='echo MOCK-report')
    compact=BashOperator(task_id='compact',bash_command='echo MOCK-compaction')
    purge=BashOperator(task_id='purge',bash_command='echo MOCK-purge')
    report >> compact >> purge
