from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from collect.ingest import run_ingestion

default_args = {
    "owner": "admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

with DAG(
    dag_id="bronze_ingest_opensky",
    description="Poll OpenSky Moroccan airspace every minute and land raw JSON in Bronze",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "bronze", "opensky"],
) as dag:

    ingest_task = PythonOperator(
        task_id="poll_opensky_to_minio_bronze",
        python_callable=run_ingestion,
        op_kwargs={"target_date": "{{ ds }}"},
    )

    trigger_silver = TriggerDagRunOperator(
        task_id="trigger_silver_spark",
        trigger_dag_id="silver_spark_transform",
        conf={"target_date": "{{ ds }}"},
        wait_for_completion=False,
    )

    ingest_task >> trigger_silver