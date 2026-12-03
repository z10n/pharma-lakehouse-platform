# Pharmaceutical Lakehouse & Pharmacovigilance Platform

An end-to-end **Data Engineering** platform simulating clinical trial telemetry and adverse drug event monitoring (Pharmacovigilance). Built on a **Medallion Architecture (Bronze / Silver / Gold)** using **Databricks (Unity Catalog & Delta Lake)**, **Apache Kafka (Redpanda)**, **Apache Airflow**, **Google Gemini AI** for automated PII discovery, **PostgreSQL**, and **Metabase**.

## Architecture & Data Flow

```text
[openFDA REST API] ──(Batch JSONL)───┐
                                     ├──► [Databricks Unity Catalog Volume]
[IoT Vitals Stream] ─► [Kafka] ──────┘               │
                                                     ▼
                                      [Bronze Layer: Delta Raw Tables]
                                                     │
                                      (Gemini LLM PII Profiler + SHA-256)
                                                     ▼
                                    [Silver Layer: Cleaned & Masked Delta]
                                                     │
                                   (Broadcast Hash Joins + Delta OPTIMIZE)
                                                     ▼
                                     [Gold Layer: Star Schema Data Marts]
                                                     │
                                          (Idempotent UPSERT ETL)
                                                     ▼
                                   [PostgreSQL DWH] ──► [Metabase BI]
```

## BI Dashboard Preview (Metabase + PostgreSQL Gold Marts)

![Pharmacovigilance Dashboard](docs/dashboard_preview.png)

## Key Engineering Highlights
* **Hybrid Batch & Streaming Ingestion:** Combines public regulatory pharmacovigilance data (`openFDA`) with real-time patient biometric telemetry streamed via Kafka (`Redpanda`) partitioned by `patient_id`.
* **Automated AI-Driven PII Governance (HIPAA/GDPR):** Profiles incoming clinical schemas using **Google Gemini 2.5 Flash** (with a resilient rule-based fallback for air-gapped VPC environments) and applies **SHA-256 cryptographic hashing** before persisting to the Silver layer.
* **Dimensional Modeling & Spark Optimization:** Implements a **Star Schema** (`dim_drugs`, `fact_adverse_events`) in the Gold layer utilizing **Broadcast Hash Joins** to eliminate shuffle overhead and Delta Lake `OPTIMIZE` for small-file compaction.
* **Idempotent Warehouse Delivery:** Uses transactional `INSERT ... ON CONFLICT DO UPDATE` (UPSERT) pipelines into PostgreSQL to guarantee zero duplicate records across DAG retries.

## Quick Start

1. **Clone & configure environment:**
   ```bash
   cp .env.example .env
   ```
2. **Start local infrastructure (Kafka, PostgreSQL, Airflow, Metabase):**
   ```bash
   docker compose up -d
   ```
3. **Run ingestion & warehouse load:**
   ```bash
   python src/ingestion/openfda_extractor.py
   python src/ingestion/patient_telemetry_producer.py
   python src/warehouse/load_gold_to_postgres.py
   ```

## Repository Structure
* `src/ingestion/` — openFDA batch extractor, Kafka telemetry producer, and Databricks Volume uploader.
* `src/databricks_jobs/` — PySpark transformations for Bronze, Silver (AI PII masking), and Gold (Star Schema).
* `src/warehouse/` — Idempotent PostgreSQL DWH loader (`UPSERT`).
* `airflow/dags/` — End-to-end Apache Airflow orchestration DAG.
* `sql/` — DDL schemas for the analytical warehouse.
* `docs/` — Dashboard screenshots and architecture assets.