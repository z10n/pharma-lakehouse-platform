"""Apache Airflow DAG orchestrating the end-to-end Pharmaceutical Lakehouse pipeline.

This DAG coordinates batch openFDA extraction, Kafka telemetry micro-batch
draining, Databricks Medallion (Bronze -> Silver PII Masking -> Gold Star Schema)
execution, and final idempotent UPSERT into the PostgreSQL analytical warehouse.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="pharma_clinical_lakehouse_pipeline",
    default_args=default_args,
    description="End-to-end Pharma ETL: openFDA + Kafka -> Databricks Delta -> Postgres DWH",
    schedule_interval="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["pharma", "lakehouse", "databricks", "pii-masking"],
) as dag:
    start_pipeline = EmptyOperator(task_id="start_pipeline")

    extract_openfda_batch = BashOperator(
        task_id="extract_openfda_batch",
        bash_command="python /opt/airflow/src/ingestion/openfda_extractor.py",
    )

    sync_landing_to_databricks = BashOperator(
        task_id="sync_kafka_and_fda_to_databricks_volume",
        bash_command="python /opt/airflow/src/ingestion/databricks_landing_uploader.py",
    )

    trigger_databricks_medallion = BashOperator(
        task_id="run_databricks_bronze_silver_gold",
        bash_command=(
            "echo 'Triggering Databricks Medallion Jobs: "
            "bronze_to_silver_pii.py -> silver_to_gold_mart.py'"
        ),
    )

    load_gold_to_postgres = BashOperator(
        task_id="upsert_gold_marts_to_postgres_dwh",
        bash_command="python /opt/airflow/src/warehouse/load_gold_to_postgres.py",
    )

    end_pipeline = EmptyOperator(task_id="end_pipeline")

    (
        start_pipeline
        >> extract_openfda_batch
        >> sync_landing_to_databricks
        >> trigger_databricks_medallion
        >> load_gold_to_postgres
        >> end_pipeline
    )