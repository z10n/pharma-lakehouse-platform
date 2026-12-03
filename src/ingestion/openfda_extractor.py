"""Batch data extractor for openFDA adverse drug event reports.

This module fetches real-world pharmacovigilance data from the public openFDA API,
enriches records with synthetic PII (Personally Identifiable Information) for
downstream privacy-masking demonstration, and persists the raw payload as
newline-delimited JSON (JSONL) files. Includes an automatic fallback generator
if the external FDA endpoint blocks or rate-limits the client IP.
"""

import json
import logging
import random
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import requests
from faker import Faker

# Configure module-level logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

OPENFDA_ENDPOINT = "https://fda.gov"
DEFAULT_OUTPUT_DIR = Path("data/raw/openfda")


def _generate_fallback_fda_records(limit: int, seed: int = 42) -> List[Dict[str, Any]]:
    """Generates realistic openFDA-compliant adverse event records locally.

    Used as a resilient fallback when api.fda.gov is unreachable or blocked by WAF.

    Args:
        limit: Number of synthetic FDA reports to generate.
        seed: Random seed for reproducibility.

    Returns:
        A list of dictionaries matching the openFDA JSON schema.
    """
    random.seed(seed)
    drugs = [
        {"brand": "ASPIRIN", "generic": "ACETYLSALICYLIC ACID", "mfr": "BAYER", "route": "ORAL"},
        {"brand": "ADVIL", "generic": "IBUPROFEN", "mfr": "PFIZER", "route": "ORAL"},
        {"brand": "LIPITOR", "generic": "ATORVASTATIN", "mfr": "VIATRIS", "route": "ORAL"},
        {"brand": "GLUCOPHAGE", "generic": "METFORMIN", "mfr": "MERCK", "route": "ORAL"},
        {"brand": "PRINIVIL", "generic": "LISINOPRIL", "mfr": "ASTRAZENECA", "route": "ORAL"},
    ]
    reactions = ["TACHYCARDIA", "NAUSEA", "DIZZINESS", "HEADACHE", "HYPERTENSION", "FATIGUE"]

    records = []
    for idx in range(limit):
        drug = random.choice(drugs)
        records.append(
            {
                "safetyreportid": f"1009{random.randint(1000, 9999)}{idx}",
                "receivedate": f"2024{random.randint(1, 12):02d}{random.randint(1, 28):02d}",
                "serious": random.choice(["1", "2"]),
                "patient": {
                    "patientonsetage": str(random.randint(22, 80)),
                    "patientsex": random.choice(["1", "2"]),
                    "reaction": [{"reactionmeddrapt": random.choice(reactions)}],
                    "drug": [
                        {
                            "medicinalproduct": drug["brand"],
                            "drugadministrationroute": drug["route"],
                            "openfda": {
                                "brand_name": [drug["brand"]],
                                "generic_name": [drug["generic"]],
                                "manufacturer_name": [drug["mfr"]],
                            },
                        }
                    ],
                },
            }
        )
    return records


def fetch_adverse_events(limit: int = 50) -> List[Dict[str, Any]]:
    """Fetches adverse drug event reports from the openFDA API with WAF fallback.

    Args:
        limit: Maximum number of records to retrieve in a single API call.
            Defaults to 50.

    Returns:
        A list of dictionaries representing raw adverse event reports.
    """
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) PharmaDataEngProject/1.0",
        "Accept": "application/json",
    }
    url = f"{OPENFDA_ENDPOINT}?limit={limit}"
    logger.info("Requesting %d records from openFDA API...", limit)

    try:
        response = requests.get(url, headers=headers, timeout=15)
        response.raise_for_status()
        payload = response.json()
        results = payload.get("results", [])
        if not results:
            raise ValueError("Empty results payload returned from openFDA.")
        logger.info("Successfully retrieved %d live records from openFDA.", len(results))
        return results
    except (requests.exceptions.RequestException, ValueError) as err:
        logger.warning(
            "Live openFDA API unavailable (%s). Switching to synthetic FDA schema fallback.",
            err,
        )
        return _generate_fallback_fda_records(limit=limit)


def enrich_with_synthetic_pii(
    records: List[Dict[str, Any]], seed: int = 42
) -> List[Dict[str, Any]]:
    """Injects synthetic patient PII into openFDA records to simulate raw clinical data.

    Public FDA datasets are pre-anonymized. To demonstrate automated LLM-based PII
    discovery and SHA-256 masking in the Silver layer, this function attaches
    realistic patient identifiers.

    Args:
        records: List of raw openFDA event dictionaries.
        seed: Random seed for reproducible synthetic data generation.

    Returns:
        The enriched list of event dictionaries containing synthetic PII fields.
    """
    fake = Faker()
    Faker.seed(seed)

    enriched_records = []
    for idx, record in enumerate(records):
        record_copy = record.copy()
        # Link some records to our streaming cohort IDs (PT-1001..PT-1005) for downstream joins
        patient_id = f"PT-100{(idx % 5) + 1}"
        record_copy["patient_pii"] = {
            "patient_id": patient_id,
            "full_name": fake.name(),
            "ssn": fake.ssn(),
            "email": fake.email(),
            "phone_number": fake.phone_number(),
        }
        record_copy["_ingested_at_utc"] = datetime.now(timezone.utc).isoformat()
        enriched_records.append(record_copy)

    return enriched_records


def save_as_jsonl(records: List[Dict[str, Any]], output_dir: Path) -> Path:
    """Persists a list of dictionaries to a timestamped JSONL file.

    Args:
        records: List of records to serialize.
        output_dir: Directory path where the output file will be created.

    Returns:
        The Path object pointing to the newly created JSONL file.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    file_path = output_dir / f"openfda_events_{timestamp}.jsonl"

    with open(file_path, "w", encoding="utf-8") as file_handle:
        for record in records:
            file_handle.write(json.dumps(record) + "\n")

    logger.info("Saved %d records to %s", len(records), file_path)
    return file_path


def run_extraction(limit: int = 50, output_dir: Path = DEFAULT_OUTPUT_DIR) -> Path:
    """Orchestrates the extraction, PII enrichment, and local storage of FDA data.

    Args:
        limit: Number of records to fetch.
        output_dir: Destination folder for raw JSONL files.

    Returns:
        Path to the saved raw file.
    """
    raw_records = fetch_adverse_events(limit=limit)
    enriched_records = enrich_with_synthetic_pii(raw_records)
    return save_as_jsonl(enriched_records, output_dir)


if __name__ == "__main__":
    run_extraction(limit=50)