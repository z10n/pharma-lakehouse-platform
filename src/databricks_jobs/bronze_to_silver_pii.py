"""Databricks PySpark job: Bronze ingestion and Silver layer AI-powered PII masking.

This module ingests raw JSONL payloads from Unity Catalog Volumes into Bronze
Delta tables, uses Google Gemini REST API via Python standard library to
automatically profile schema fields for Personally Identifiable Information (PII),
applies SHA-256 cryptographic hashing to detected PII columns, and writes
deduplicated Silver Delta tables.
"""

import json
import logging
import os
import urllib.error
import urllib.request
from typing import Dict, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("BronzeToSilverPII")

CATALOG_NAME = "pharma_catalog"  # Change to 'workspace' if using default catalog
VOLUME_BASE = f"/Volumes/{CATALOG_NAME}/landing/raw_zone"


def get_spark_session() -> SparkSession:
    """Retrieves or initializes the active Databricks SparkSession.

    Returns:
        An active SparkSession instance.
    """
    return SparkSession.builder.appName("PharmaBronzeToSilverPII").getOrCreate()


def ingest_raw_to_bronze(spark: SparkSession) -> None:
    """Reads raw JSONL files from Unity Catalog Volumes into Bronze Delta tables.

    Args:
        spark: Active SparkSession instance.
    """
    logger.info("Ingesting raw openFDA JSONL into Bronze Delta table...")
    df_fda_raw = (
        spark.read.option("inferSchema", "true")
        .json(f"{VOLUME_BASE}/openfda/*.jsonl")
        .withColumn("_bronze_ingested_at", F.current_timestamp())
    )
    df_fda_raw.write.format("delta").mode("overwrite").option(
        "mergeSchema", "true"
    ).saveAsTable(f"{CATALOG_NAME}.bronze.openfda_raw")

    logger.info("Ingesting raw Kafka telemetry JSONL into Bronze Delta table...")
    df_tel_raw = (
        spark.read.option("inferSchema", "true")
        .json(f"{VOLUME_BASE}/telemetry/*.jsonl")
        .withColumn("_bronze_ingested_at", F.current_timestamp())
    )
    df_tel_raw.write.format("delta").mode("overwrite").option(
        "mergeSchema", "true"
    ).saveAsTable(f"{CATALOG_NAME}.bronze.telemetry_raw")


def detect_pii_columns_with_gemini(
    sample_records: List[Dict], api_key: str
) -> List[str]:
    """Uses Google Gemini REST API to automatically identify PII columns from sample data.

    Uses Python's built-in urllib to avoid external SDK dependency conflicts
    in serverless Spark environments.

    Args:
        sample_records: A small list of dictionary rows representing table columns.
        api_key: Google AI Studio Gemini API key.

    Returns:
        A list of column names identified as containing PII (e.g., SSN, name, email).
    """
    fallback_pii_cols = ["patient_full_name", "patient_ssn", "patient_email", "patient_phone"]

    if not api_key or api_key == "ВСТАВЬТЕ_ВАШ_КЛЮЧ_GEMINI_СЮДА":
        logger.warning("GEMINI_API_KEY not provided. Falling back to rule-based PII list.")
        return fallback_pii_cols

    scheme = "https"
    host = "://googleapis.com"
    path = f"/v1beta/models/gemini-2.5-flash:generateContent?key={api_key}"
    endpoint = f"{scheme}://{host}{path}"

    prompt = (
        "You are a Healthcare Data Privacy Officer (HIPAA/GDPR expert). "
        "Analyze the following JSON sample rows from a clinical dataset and identify "
        "all column names that contain Personally Identifiable Information (PII) "
        "such as full names, SSNs, email addresses, or phone numbers. "
        "Do NOT include anonymized clinical IDs like 'patient_id' (e.g., PT-1001) or drug names. "
        'Return ONLY a valid JSON array of column names, e.g., ["col1", "col2"].\n\n'
        f"Sample Data:\n{json.dumps(sample_records, indent=2, default=str)}"
    )

    payload = json.dumps({"contents": [{"parts": [{"text": prompt}]}]}).encode("utf-8")
    req = urllib.request.Request(
        endpoint,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            response_data = json.loads(resp.read().decode("utf-8"))
            candidates = response_data.get("candidates", [])
            parts = candidates[0]["content"]["parts"]
            raw_text = parts[0]["text"]
            cleaned_text = (
                raw_text.strip().removeprefix("```json").removesuffix("```").strip()
            )
            detected_cols = json.loads(cleaned_text)

            if isinstance(detected_cols, list):
                logger.info("Gemini AI successfully detected PII columns: %s", detected_cols)
                print(f"[AI PII Profiler] Gemini detected columns: {detected_cols}")
                return detected_cols
    except Exception as exc:
        logger.error("Gemini REST PII profiling failed (%s). Using fallback list.", exc)
        print(f"[AI PII Profiler] Fallback triggered due to: {exc}")

    return fallback_pii_cols

def transform_fda_to_silver(spark: SparkSession, gemini_api_key: str) -> DataFrame:
    """Flattens Bronze openFDA records, masks LLM-detected PII, and writes Silver table.

    Args:
        spark: Active SparkSession instance.
        gemini_api_key: API key for Gemini PII profiling.

    Returns:
        The cleaned and PII-masked Silver DataFrame.
    """
    df_bronze = spark.table(f"{CATALOG_NAME}.bronze.openfda_raw")

    # Flatten nested JSON structures into clean tabular columns
    df_flat = df_bronze.select(
        F.col("safetyreportid").alias("event_id"),
        F.to_date(F.col("receivedate"), "yyyyMMdd").alias("report_date"),
        (F.col("serious") == "1").alias("is_serious"),
        F.col("patient.patientonsetage").cast("int").alias("patient_age"),
        F.element_at(F.col("patient.reaction.reactionmeddrapt"), 1).alias("reaction_term"),
        F.element_at(F.col("patient.drug.medicinalproduct"), 1).alias("drug_brand_name"),
        F.element_at(F.col("patient.drug.openfda.generic_name"), 1).getItem(0).alias("drug_generic_name"),
        F.element_at(F.col("patient.drug.openfda.manufacturer_name"), 1).getItem(0).alias("manufacturer"),
        F.element_at(F.col("patient.drug.drugadministrationroute"), 1).alias("route"),
        F.col("patient_pii.patient_id").alias("patient_id"),
        F.col("patient_pii.full_name").alias("patient_full_name"),
        F.col("patient_pii.ssn").alias("patient_ssn"),
        F.col("patient_pii.email").alias("patient_email"),
        F.col("patient_pii.phone_number").alias("patient_phone"),
    ).dropDuplicates(["event_id"])

    # Extract 3 sample rows for Gemini LLM schema profiling
    sample_rows = [row.asDict() for row in df_flat.limit(3).collect()]
    pii_columns = detect_pii_columns_with_gemini(sample_rows, gemini_api_key)

    # Apply SHA-256 cryptographic hashing to every PII column discovered by Gemini
    df_masked = df_flat
    for col_name in pii_columns:
        if col_name in df_masked.columns:
            logger.info("Applying SHA-256 masking to PII column: '%s'", col_name)
            df_masked = df_masked.withColumn(
                col_name, F.sha2(F.col(col_name).cast("string"), 256)
            )

    df_masked = df_masked.withColumn("_silver_processed_at", F.current_timestamp())

    df_masked.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG_NAME}.silver.openfda_cleaned"
    )
    logger.info("Successfully wrote Silver table: %s.silver.openfda_cleaned", CATALOG_NAME)
    return df_masked


def transform_telemetry_to_silver(spark: SparkSession) -> DataFrame:
    """Cleans and flattens Bronze Kafka telemetry records into Silver Delta table.

    Args:
        spark: Active SparkSession instance.

    Returns:
        The cleaned Silver telemetry DataFrame.
    """
    df_tel_bronze = spark.table(f"{CATALOG_NAME}.bronze.telemetry_raw")

    df_tel_silver = (
        df_tel_bronze.select(
            F.to_timestamp("event_timestamp_utc").alias("event_timestamp"),
            F.col("patient_id"),
            F.col("trial_id"),
            F.upper(F.col("administered_drug")).alias("administered_drug"),
            F.col("vitals.heart_rate_bpm").cast("int").alias("heart_rate_bpm"),
            F.col("vitals.blood_pressure").alias("blood_pressure"),
            F.col("vitals.body_temp_celsius").cast("double").alias("body_temp_celsius"),
        )
        .filter(F.col("heart_rate_bpm").between(30, 220))  # Data quality guardrail
        .dropDuplicates(["patient_id", "event_timestamp"])
        .withColumn("_silver_processed_at", F.current_timestamp())
    )

    df_tel_silver.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG_NAME}.silver.telemetry_cleaned"
    )
    logger.info("Successfully wrote Silver table: %s.silver.telemetry_cleaned", CATALOG_NAME)
    return df_tel_silver


if __name__ == "__main__":
    spark_session = get_spark_session()
    gemini_key = os.getenv("GEMINI_API_KEY", "")

    ingest_raw_to_bronze(spark_session)
    df_silver_fda = transform_fda_to_silver(spark_session, gemini_api_key=gemini_key)
    df_silver_tel = transform_telemetry_to_silver(spark_session)

    display(df_silver_fda.limit(5))