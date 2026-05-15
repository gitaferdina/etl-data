import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

from data_processing.etl_process import (
    task_clean_data,
    task_insert_db,
    task_export_files,
    task_cleanup_prev,
)


def on_failure(context):
    print(
        f"[ALERT] DAG={context['dag'].dag_id} | "
        f"TASK={context['task_instance'].task_id} | "
        f"ERROR={context.get('exception')}"
    )


default_args = {
    "owner": "data-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_failure,
}

dag = DAG(
    dag_id="etl_scrap_pipeline",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["etl", "scrap"],
)

cleanup_prev = PythonOperator(task_id="cleanup_prev", python_callable=task_cleanup_prev, dag=dag)
clean = PythonOperator(task_id="clean_data", python_callable=task_clean_data, dag=dag)
insert = PythonOperator(task_id="insert_db", python_callable=task_insert_db, dag=dag)
export = PythonOperator(task_id="export_files", python_callable=task_export_files, dag=dag)

cleanup_prev >> clean >> insert >> export