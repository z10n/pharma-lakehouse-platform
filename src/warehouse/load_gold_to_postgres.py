"""Idempotent Gold layer loader from Databricks CSV exports into PostgreSQL DWH.

This module reads exported Star Schema dimension and fact datasets from the
Gold layer and performs transactional UPSERT (INSERT ... ON CONFLICT DO UPDATE)
operations into the target PostgreSQL analytical warehouse (Redshift emulator).
"""

import csv
import logging
import os
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

GOLD_DATA_DIR = Path("data/gold")


def get_postgres_connection():
    """Creates and returns a PostgreSQL database connection using .env credentials.

    Returns:
        An active psycopg2 connection object.
    """
    return psycopg2.connect(
        host="127.0.0.1",
        port=5432,
        dbname=os.getenv("POSTGRES_DB", "pharma_dwh"),
        user=os.getenv("POSTGRES_USER", "pharma_admin"),
        password=os.getenv("POSTGRES_PASSWORD", "pharma_secret_pass"),
    )


def upsert_dim_drugs(cursor, csv_path: Path) -> int:
    """Loads drug dimension records into gold.dim_drugs using idempotent UPSERT.

    Args:
        cursor: Active psycopg2 database cursor.
        csv_path: Path to the exported dim_drugs.csv file.

    Returns:
        Number of processed dimension rows.
    """
    query = """
        INSERT INTO gold.dim_drugs (drug_id, brand_name, generic_name, manufacturer, route, updated_at)
        VALUES (%s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (drug_id) DO UPDATE SET
            brand_name = EXCLUDED.brand_name,
            generic_name = EXCLUDED.generic_name,
            manufacturer = EXCLUDED.manufacturer,
            route = EXCLUDED.route,
            updated_at = CURRENT_TIMESTAMP;
    """
    count = 0
    with open(csv_path, mode="r", encoding="utf-8") as file_handle:
        reader = csv.DictReader(file_handle)
        for row in reader:
            cursor.execute(
                query,
                (
                    row["drug_id"],
                    row["brand_name"],
                    row.get("generic_name") or "UNKNOWN",
                    row.get("manufacturer") or "UNKNOWN",
                    row.get("route") or "ORAL",
                ),
            )
            count += 1
    logger.info("Upserted %d rows into gold.dim_drugs.", count)
    return count


def upsert_fact_events(cursor, csv_path: Path) -> int:
    """Loads adverse event fact records into gold.fact_adverse_events using UPSERT.

    Args:
        cursor: Active psycopg2 database cursor.
        csv_path: Path to the exported fact_adverse_events.csv file.

    Returns:
        Number of processed fact rows.
    """
    query = """
        INSERT INTO gold.fact_adverse_events (
            event_id, patient_hash_id, drug_id, reaction_term,
            is_serious, heart_rate_avg, report_date, processed_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (event_id) DO UPDATE SET
            patient_hash_id = EXCLUDED.patient_hash_id,
            drug_id = EXCLUDED.drug_id,
            reaction_term = EXCLUDED.reaction_term,
            is_serious = EXCLUDED.is_serious,
            heart_rate_avg = EXCLUDED.heart_rate_avg,
            report_date = EXCLUDED.report_date,
            processed_at = CURRENT_TIMESTAMP;
    """
    count = 0
    with open(csv_path, mode="r", encoding="utf-8") as file_handle:
        reader = csv.DictReader(file_handle)
        for row in reader:
            is_serious_bool = str(row.get("is_serious", "")).lower() in ("true", "1", "t")
            cursor.execute(
                query,
                (
                    row["event_id"],
                    row["patient_hash_id"],
                    row.get("drug_id") or None,
                    row.get("reaction_term") or "UNSPECIFIED",
                    is_serious_bool,
                    int(float(row.get("heart_rate_avg") or 75)),
                    row.get("report_date") or "2024-01-01",
                ),
            )
            count += 1
    logger.info("Upserted %d rows into gold.fact_adverse_events.", count)
    return count


def run_warehouse_load() -> None:
    """Executes transactional loading of Dimension followed by Fact tables."""
    dim_path = GOLD_DATA_DIR / "dim_drugs.csv"
    fact_path = GOLD_DATA_DIR / "fact_adverse_events.csv"

    conn = get_postgres_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                upsert_dim_drugs(cur, dim_path)
                upsert_fact_events(cur, fact_path)
        logger.info("Gold layer DWH synchronization completed successfully.")
    finally:
        conn.close()


if __name__ == "__main__":
    run_warehouse_load()