"""Kafka micro-batch consumer and Databricks Unity Catalog Volume uploader.

This module consumes patient telemetry events from the local Kafka (Redpanda)
topic, persists them as a micro-batch JSONL file, and uploads both openFDA
batch files and Kafka telemetry files into a Databricks Unity Catalog Volume
using the official Databricks SDK.
"""

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv
from kafka import KafkaConsumer

# Load environment variables from .env file
load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = "127.0.0.1:19092"
KAFKA_TOPIC = "patient_vitals_stream"
TELEMETRY_OUTPUT_DIR = Path("data/raw/kafka_telemetry")
OPENFDA_OUTPUT_DIR = Path("data/raw/openfda")

# Target Unity Catalog Volume path (change 'pharma_catalog' to 'workspace' if needed)
DATABRICKS_VOLUME_ROOT = "/Volumes/pharma_catalog/landing/raw_zone"


def consume_kafka_microbatch(
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
    topic: str = KAFKA_TOPIC,
    output_dir: Path = TELEMETRY_OUTPUT_DIR,
    timeout_ms: int = 10000,
) -> Optional[Path]:
    """Consumes available messages from a Kafka topic and saves them as JSONL.

    Reads from the earliest offset without committing consumer group offsets,
    ensuring idempotent micro-batch extraction during local development.

    Args:
        bootstrap_servers: Kafka broker host and port.
        topic: Name of the Kafka topic to consume from.
        output_dir: Local directory where the micro-batch JSONL will be saved.
        timeout_ms: Consumer poll timeout in milliseconds to stop after draining queue.

    Returns:
        Path to the saved JSONL file, or None if no messages were found.
    """
    logger.info("Connecting to Kafka topic '%s' at %s...", topic, bootstrap_servers)
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=timeout_ms,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    records = []
    for message in consumer:
        record = message.value
        record["_kafka_partition"] = message.partition
        record["_kafka_offset"] = message.offset
        records.append(record)

    consumer.close()

    if not records:
        logger.warning("No messages found in Kafka topic '%s'.", topic)
        return None

    output_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    file_path = output_dir / f"vitals_stream_{timestamp}.jsonl"

    with open(file_path, "w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec) + "\n")

    logger.info("Consumed %d Kafka messages into %s", len(records), file_path)
    return file_path

def upload_file_to_volume(
    client: WorkspaceClient, local_path: Path, volume_subfolder: str
) -> str:
    """Uploads a local file to a specified subfolder in a Databricks Volume.

    Args:
        client: Authenticated Databricks WorkspaceClient instance.
        local_path: Path to the local file to upload.
        volume_subfolder: Target subfolder name inside DATABRICKS_VOLUME_ROOT.

    Returns:
        The full remote DBFS/Volume path of the uploaded file.
    """
    remote_path = f"{DATABRICKS_VOLUME_ROOT}/{volume_subfolder}/{local_path.name}"
    logger.info("Uploading %s -> %s", local_path, remote_path)

    with open(local_path, "rb") as file_stream:
        client.files.upload(remote_path, file_stream, overwrite=True)

    logger.info("Successfully uploaded to Databricks Volume: %s", remote_path)
    return remote_path


def run_landing_sync() -> None:
    """Executes Kafka draining and syncs raw datasets to Databricks Volumes."""
    client = WorkspaceClient(
        host=os.getenv("DATABRICKS_HOST"),
        token=os.getenv("DATABRICKS_TOKEN"),
    )

    # 1. Drain Kafka stream into a local micro-batch and upload
    kafka_file = consume_kafka_microbatch()
    if kafka_file and kafka_file.exists():
        upload_file_to_volume(client, kafka_file, volume_subfolder="telemetry")

    # 2. Find the latest openFDA batch file and upload
    fda_files = sorted(OPENFDA_OUTPUT_DIR.glob("openfda_events_*.jsonl"))
    if fda_files:
        latest_fda_file = fda_files[-1]
        upload_file_to_volume(client, latest_fda_file, volume_subfolder="openfda")
    else:
        logger.warning("No openFDA files found in %s", OPENFDA_OUTPUT_DIR)


if __name__ == "__main__":
    run_landing_sync()