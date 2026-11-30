from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from spark.bronze_to_silver import run_silver_transform

default_args = {
    "owner": "admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _run_silver(**context) -> str:
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}
    target_date = conf.get("target_date") or context["ds"]
    return run_silver_transform(target_date=target_date)


with DAG(
    dag_id="silver_spark_transform",
    description="PySpark Bronze-to-Silver cleaning, deduplication, and deadband phase classification",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "silver", "pyspark"],
) as dag:

    spark_silver_task = PythonOperator(
        task_id="pyspark_bronze_to_silver_parquet",
        python_callable=_run_silver,
    )

    trigger_gold = TriggerDagRunOperator(
        task_id="trigger_gold_dbt",
        trigger_dag_id="gold_dbt_warehouse",
        wait_for_completion=False,
    )

    spark_silver_task >> trigger_gold