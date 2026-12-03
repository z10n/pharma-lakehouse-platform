"""Databricks PySpark job: Silver to Gold Star Schema dimensional modeling.

This module aggregates patient biometric telemetry, joins it with masked
openFDA adverse event reports using Broadcast Hash Joins to eliminate shuffle
overhead, builds a Star Schema (dim_drugs, fact_adverse_events) in the Gold
layer, and runs Delta Lake OPTIMIZE commands.
"""

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("SilverToGoldMart")

CATALOG_NAME = "pharma_catalog"  # Change to 'workspace' if using default catalog


def get_spark_session() -> SparkSession:
    """Retrieves or initializes the active Databricks SparkSession.

    Returns:
        An active SparkSession instance.
    """
    return SparkSession.builder.appName("PharmaSilverToGoldMart").getOrCreate()


def build_dim_drugs(spark: SparkSession) -> DataFrame:
    """Builds the drug dimension table (gold.dim_drugs) from Silver openFDA data.

    Generates a deterministic surrogate key (drug_id) using SHA-256 hashing of
    normalized brand and generic drug names.

    Args:
        spark: Active SparkSession instance.

    Returns:
        The Gold dimension DataFrame (dim_drugs).
    """
    df_fda = spark.table(f"{CATALOG_NAME}.silver.openfda_cleaned")

    df_dim_drugs = (
        df_fda.select(
            F.upper(F.trim(F.col("drug_brand_name"))).alias("brand_name"),
            F.upper(F.trim(F.col("drug_generic_name"))).alias("generic_name"),
            F.upper(F.trim(F.col("manufacturer"))).alias("manufacturer"),
            F.upper(F.trim(F.col("route"))).alias("route"),
        )
        .filter(F.col("brand_name").isNotNull())
        .dropDuplicates(["brand_name"])
        .withColumn("drug_id", F.substring(F.sha2(F.col("brand_name"), 256), 1, 16))
        .withColumn("updated_at", F.current_timestamp())
        .select("drug_id", "brand_name", "generic_name", "manufacturer", "route", "updated_at")
    )

    df_dim_drugs.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG_NAME}.gold.dim_drugs"
    )
    logger.info("Successfully built Gold dimension table: %s.gold.dim_drugs", CATALOG_NAME)
    return df_dim_drugs


def build_fact_adverse_events(
    spark: SparkSession, df_dim_drugs: DataFrame
) -> DataFrame:
    """Builds the fact table (gold.fact_adverse_events) via Broadcast Joins.

    Aggregates Silver streaming vitals per patient and drug, then joins with
    masked openFDA adverse event reports and the drug dimension table.

    Args:
        spark: Active SparkSession instance.
        df_dim_drugs: The Gold drug dimension DataFrame for surrogate key lookup.

    Returns:
        The Gold fact DataFrame (fact_adverse_events).
    """
    df_fda = spark.table(f"{CATALOG_NAME}.silver.openfda_cleaned")
    df_telemetry = spark.table(f"{CATALOG_NAME}.silver.telemetry_cleaned")

    # Aggregate streaming patient vitals per patient_id
    df_vitals_agg = df_telemetry.groupBy("patient_id").agg(
        F.round(F.avg("heart_rate_bpm"), 0).cast("int").alias("heart_rate_avg"),
        F.max("heart_rate_bpm").alias("heart_rate_max"),
        F.count("*").alias("telemetry_readings_count"),
    )

    # Normalize join key on FDA dataset
    df_fda_norm = df_fda.withColumn(
        "brand_name_norm", F.upper(F.trim(F.col("drug_brand_name")))
    )

    # Perform Broadcast Hash Joins with small dimension and aggregated telemetry tables
    df_fact = (
        df_fda_norm.join(
            F.broadcast(df_dim_drugs.select("drug_id", "brand_name")),
            df_fda_norm["brand_name_norm"] == df_dim_drugs["brand_name"],
            how="left",
        )
        .join(
            F.broadcast(df_vitals_agg),
            on="patient_id",
            how="left",
        )
        .select(
            F.col("event_id"),
            # Hash patient_id in Gold so clinical cohort IDs are also pseudonymized
            F.substring(F.sha2(F.col("patient_id"), 256), 1, 16).alias("patient_hash_id"),
            F.col("drug_id"),
            F.col("reaction_term"),
            F.col("is_serious"),
            F.coalesce(F.col("heart_rate_avg"), F.lit(75)).alias("heart_rate_avg"),
            F.col("report_date"),
            F.current_timestamp().alias("processed_at"),
        )
        .dropDuplicates(["event_id"])
    )

    df_fact.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG_NAME}.gold.fact_adverse_events"
    )
    logger.info(
        "Successfully built Gold fact table: %s.gold.fact_adverse_events", CATALOG_NAME
    )
    return df_fact


def optimize_gold_tables(spark: SparkSession) -> None:
    """Runs Delta Lake OPTIMIZE on Gold tables to compact small Parquet files.

    Args:
        spark: Active SparkSession instance.
    """
    for table_name in ["dim_drugs", "fact_adverse_events"]:
        full_name = f"{CATALOG_NAME}.gold.{table_name}"
        logger.info("Running Delta OPTIMIZE on %s...", full_name)
        spark.sql(f"OPTIMIZE {full_name}")


if __name__ == "__main__":
    spark_session = get_spark_session()

    dim_drugs_df = build_dim_drugs(spark_session)
    fact_events_df = build_fact_adverse_events(spark_session, dim_drugs_df)
    optimize_gold_tables(spark_session)

    display(fact_events_df.limit(10))

dim_drugs_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(
    "/Volumes/pharma_catalog/landing/raw_zone/export_dim_drugs"
)
fact_events_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(
    "/Volumes/pharma_catalog/landing/raw_zone/export_fact_events"
)