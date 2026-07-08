"""PULSO weekly pipeline: DOH PDFs -> DuckDB -> dbt -> quality copilot -> forecast.

Runs on self-hosted Airflow (Oracle Always Free ARM VM, CeleryExecutor).
Backfill-safe: every task is idempotent per logical_date.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

PROJECT_DIR = "/opt/pulso"
DBT_DIR = f"{PROJECT_DIR}/transform"

default_args = {
    "owner": "gervi",
    "retries": 3,
    "retry_delay": timedelta(minutes=10),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="pulso_weekly",
    description="Philippine health data: extract, transform, audit, forecast",
    schedule="@weekly",
    start_date=datetime(2024, 1, 1),
    catchup=True,  # backfill historical FHSIS releases
    max_active_runs=1,
    default_args=default_args,
    tags=["pulso", "health", "production"],
) as dag:

    def _extract(ds: str, **_):
        from extractors.fhsis_pdf import extract_fhsis_for_date
        return extract_fhsis_for_date(ds)

    def _load(ds: str, **_):
        from extractors.load import load_parquet_to_duckdb
        return load_parquet_to_duckdb(ds)

    def _copilot(**context):
        from copilot.profiler import run_quality_audit
        return run_quality_audit(context)

    def _forecast(ds: str, **_):
        from ml.forecast import train_and_log
        return train_and_log(ds)

    extract_pdfs = PythonOperator(task_id="extract_doh_fhsis", python_callable=_extract)

    load_duckdb = PythonOperator(task_id="load_to_duckdb", python_callable=_load)

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {DBT_DIR} && dbt build --profiles-dir . --fail-fast",
    )

    # Runs even if dbt tests fail — a broken load is exactly when we want a diagnosis.
    quality_copilot = PythonOperator(
        task_id="ai_quality_copilot",
        python_callable=_copilot,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    forecast = PythonOperator(task_id="forecast_dengue_by_region", python_callable=_forecast)

    extract_pdfs >> load_duckdb >> dbt_build >> quality_copilot >> forecast
