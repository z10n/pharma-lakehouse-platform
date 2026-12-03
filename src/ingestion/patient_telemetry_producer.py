"""Streaming telemetry producer simulating clinical trial patient vitals.

This module generates continuous biometric events (heart rate, blood pressure,
body temperature) for clinical trial participants and publishes them to an
Apache Kafka (Redpanda) topic in JSON format.
"""

import json
import logging
import random
import time
from datetime import datetime, timezone
from typing import Any, Dict

from kafka import KafkaProducer
from kafka.errors import KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = "localhost:19092"
TOPIC_NAME = "patient_vitals_stream"

# Simulated pool of clinical trial participants and assigned drugs
TRIAL_COHORT = [
    {"patient_id": "PT-1001", "trial_id": "NCT05891234", "drug_name": "ASPIRIN"},
    {"patient_id": "PT-1002", "trial_id": "NCT05891234", "drug_name": "IBUPROFEN"},
    {"patient_id": "PT-1003", "trial_id": "NCT05899876", "drug_name": "ATORVASTATIN"},
    {"patient_id": "PT-1004", "trial_id": "NCT05899876", "drug_name": "METFORMIN"},
    {"patient_id": "PT-1005", "trial_id": "NCT05891234", "drug_name": "LISINOPRIL"},
]


def create_kafka_producer(bootstrap_servers: str) -> KafkaProducer:
    """Initializes and returns a configured KafkaProducer instance.

    Args:
        bootstrap_servers: Comma-separated string of Kafka broker host:port pairs.

    Returns:
        An active KafkaProducer configured with JSON serialization and acks='all'.
    """
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",  # Wait for full commit to ensure zero data loss
        retries=3,
    )


def generate_vital_reading() -> Dict[str, Any]:
    """Generates a single simulated biometric telemetry event for a patient.

    Occasionally injects anomalous heart rate spikes (>120 bpm) to simulate
    potential adverse drug reactions.

    Returns:
        A dictionary containing patient ID, trial metadata, and vital signs.
    """
    subject = random.choice(TRIAL_COHORT)
    is_anomaly = random.random() < 0.15  # 15% chance of tachycardia spike

    heart_rate = random.randint(125, 160) if is_anomaly else random.randint(60, 95)
    systolic_bp = random.randint(145, 175) if is_anomaly else random.randint(110, 130)
    diastolic_bp = random.randint(90, 110) if is_anomaly else random.randint(70, 85)

    return {
        "event_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "patient_id": subject["patient_id"],
        "trial_id": subject["trial_id"],
        "administered_drug": subject["drug_name"],
        "vitals": {
            "heart_rate_bpm": heart_rate,
            "blood_pressure": f"{systolic_bp}/{diastolic_bp}",
            "body_temp_celsius": round(random.uniform(36.4, 38.2), 1),
        },
        "device_status": "OK",
    }


def stream_telemetry(
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
    topic: str = TOPIC_NAME,
    interval_sec: float = 1.0,
    max_events: int = 30,
) -> None:
    """Publishes a stream of patient telemetry events to a Kafka topic.

    Args:
        bootstrap_servers: Kafka broker address.
        topic: Target Kafka topic name.
        interval_sec: Delay in seconds between consecutive messages.
        max_events: Total number of events to publish before stopping.
            Set to 0 for infinite streaming.
    """
    producer = create_kafka_producer(bootstrap_servers)
    logger.info("Connected to Kafka at %s. Streaming to topic '%s'...", bootstrap_servers, topic)

    events_sent = 0
    try:
        while max_events == 0 or events_sent < max_events:
            event = generate_vital_reading()
            partition_key = event["patient_id"]

            future = producer.send(topic, key=partition_key, value=event)
            record_metadata = future.get(timeout=10)

            events_sent += 1
            logger.info(
                "[%d] Sent event for %s (HR: %d bpm) -> partition=%d, offset=%d",
                events_sent,
                partition_key,
                event["vitals"]["heart_rate_bpm"],
                record_metadata.partition,
                record_metadata.offset,
            )
            time.sleep(interval_sec)

    except KafkaError as err:
        logger.error("Failed to publish message to Kafka: %s", err)
    except KeyboardInterrupt:
        logger.info("Streaming interrupted by user.")
    finally:
        producer.flush()
        producer.close()
        logger.info("Kafka producer closed. Total events sent: %d", events_sent)


if __name__ == "__main__":
    # Send 30 test events (1 per second) for local verification
    stream_telemetry(max_events=30, interval_sec=1.0)