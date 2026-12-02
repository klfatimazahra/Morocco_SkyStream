from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "admin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

DBT_PROJECT_DIR = "/opt/airflow/dbt"

with DAG(
    dag_id="gold_dbt_warehouse",
    description="Run dbt seed, Bronze source freshness, SCD2 snapshot, star schema build, and Gold Parquet exports",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "gold", "dbt", "duckdb"],
) as dag:

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt deps --profiles-dir .",
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed_airports",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt seed --full-refresh --profiles-dir .",
    )

    dbt_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt source freshness --profiles-dir .",
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_scd2_snapshot",
        bash_command="cd /opt/airflow/dbt && dbt run --select staging --profiles-dir . && dbt snapshot --profiles-dir .",
    )

    dbt_build = BashOperator(
        task_id="dbt_build_marts_and_kpis",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt build --profiles-dir .",
    )

    dbt_deps >> dbt_seed >> dbt_freshness >> dbt_snapshot >> dbt_build