
import json
import os
import time
import re
from pathlib import Path
from collections import Counter
from datetime import datetime

from kafka import KafkaConsumer
from elasticsearch import Elasticsearch, helpers


# ==================================================
# 1. CONFIGURATION
# ==================================================

PROJECT_DIR = Path(__file__).resolve().parent.parent

OUTPUT_DIR = PROJECT_DIR / "output"

OUTPUT_FILE = OUTPUT_DIR / "kafka_events.jsonl"

FAILED_FILE = OUTPUT_DIR / "failed_kafka_events.jsonl"

KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

TOPICS = [
    "pipeline-events",
    "application-logs",
    "quality-events"
]

ES_URL = os.getenv(
    "ES_URL",
    os.getenv(
        "ELASTICSEARCH_URL",
        "http://localhost:9200"
    )
)

ES_INDEX = "vynelix-kafka-events"

# IMPORTANT: Preserve the existing consumer group.
CONSUMER_GROUP = "vynelix-es-consumer-v2"

BATCH_SIZE = 1000

IDLE_TIMEOUT_SECONDS = 10

POLL_TIMEOUT_MS = 1000

REQUIRED_FIELDS = [
    "event_id",
    "execution_id",
    "event_timestamp",
    "pipeline_name",
    "status"
]

BOOLEAN_FIELDS = {
    "schema_changed",
    "has_quality_issue",
    "is_failed",
    "is_slow",
    "missing_required_field",
    "duplicate_event_id",
    "record_count_anomaly",
    "reported_missing_records",
    "reported_duplicate_records",
    "schema_change_detected"
}


# ==================================================
# 2. HELPER FUNCTIONS
# ==================================================

def to_number(value):

    if value is None or str(value).strip() == "":
        return None

    try:
        return float(value)

    except (ValueError, TypeError):
        return None


def is_missing(value):

    return (
        value is None
        or str(value).strip() == ""
    )


def normalize_event_timestamp(event):

    value = event.get("event_timestamp")

    if is_missing(value):
        return False

    value = str(value).strip()

    # Fix malformed timestamps such as:
    # 2026-12-15T11.29.20+00.00

    pattern = (
        r"^(\d{4}-\d{2}-\d{2}T)"
        r"(\d{2})\.(\d{2})\.(\d{2})"
        r"([+-])(\d{2})\.(\d{2})$"
    )

    match = re.match(pattern, value)

    if match:

        value = (
            f"{match.group(1)}"
            f"{match.group(2)}:{match.group(3)}:{match.group(4)}"
            f"{match.group(5)}{match.group(6)}:{match.group(7)}"
        )

    try:

        datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

        event["event_timestamp"] = value

        return True

    except (ValueError, TypeError):

        return False


def normalize_boolean_fields(event):

    for field in BOOLEAN_FIELDS:

        if field not in event:
            continue

        value = event[field]

        if isinstance(value, bool) or value is None:
            continue

        if isinstance(value, str):

            value = value.strip().lower()

            if value in ("true", "1", "yes", "y"):
                event[field] = True

            elif value in ("false", "0", "no", "n"):
                event[field] = False

        elif isinstance(value, (int, float)):

            if value in (0, 1):
                event[field] = bool(value)

    return event


def append_jsonl_safely(file_path, records):

    if not records:
        return

    with file_path.open("a", encoding="utf-8") as file:

        for record in records:

            file.write(
                json.dumps(
                    record,
                    ensure_ascii=False,
                    default=str
                ) + "\n"
            )

        file.flush()
        os.fsync(file.fileno())


# ==================================================
# 3. EVENT ENRICHMENT
# ==================================================

def enrich_events(events):

    event_id_counts = Counter()

    for message, event in events:

        event_id = event.get("event_id")

        if event_id is not None:

            event_id_counts[
                (message.topic, str(event_id))
            ] += 1

    for message, event in events:

        event["is_failed"] = (
            str(event.get("status", "")).upper() == "FAILED"
        )

        duration = to_number(
            event.get("duration_seconds")
        )

        expected_duration = to_number(
            event.get("expected_duration_seconds")
        )

        event["is_slow"] = (
            duration is not None
            and expected_duration is not None
            and expected_duration > 0
            and duration > expected_duration * 1.5
        )

        event["missing_required_field"] = any(
            is_missing(event.get(field))
            for field in REQUIRED_FIELDS
        )

        event_id = event.get("event_id")

        event["duplicate_event_id"] = (
            event_id is not None
            and event_id_counts[
                (message.topic, str(event_id))
            ] > 1
        )

        expected_records = to_number(
            event.get("expected_record_count")
        )

        records_out = to_number(
            event.get("records_out")
        )

        event["record_count_anomaly"] = (
            expected_records is not None
            and records_out is not None
            and expected_records > 0
            and (
                records_out < expected_records * 0.8
                or records_out > expected_records * 1.2
            )
        )

        missing_count = to_number(
            event.get("missing_value_count")
        )

        event["reported_missing_records"] = (
            missing_count is not None
            and missing_count > 0
        )

        duplicate_count = to_number(
            event.get("duplicate_record_count")
        )

        event["reported_duplicate_records"] = (
            duplicate_count is not None
            and duplicate_count > 0
        )

        schema_value = str(
            event.get("schema_changed", "")
        ).strip().lower()

        event["schema_change_detected"] = (
            schema_value in ("true", "1", "yes", "y")
        )

        event["has_quality_issue"] = any([
            event["missing_required_field"],
            event["duplicate_event_id"],
            event["record_count_anomaly"],
            event["reported_missing_records"],
            event["reported_duplicate_records"],
            event["schema_change_detected"]
        ])

        event["source_topic"] = message.topic

    return events


# ==================================================
# 4. PROCESS ONE BATCH
# ==================================================

def process_batch(consumer, es, messages, statistics):

    valid_events = []
    invalid_events = []

    for records in messages.values():

        for message in records:

            statistics["received"] += 1

            event = message.value

            # --------------------------------------
            # VALIDATE JSON OBJECT
            # --------------------------------------

            if not isinstance(event, dict):

                invalid_events.append({
                    "topic": message.topic,
                    "partition": message.partition,
                    "offset": message.offset,
                    "reason": "Event is not a JSON object",
                    "event": event
                })

                continue

            # --------------------------------------
            # VALIDATE REQUIRED FIELDS
            # --------------------------------------

            missing_fields = [
                field
                for field in REQUIRED_FIELDS
                if is_missing(event.get(field))
            ]

            if missing_fields:

                invalid_events.append({
                    "topic": message.topic,
                    "partition": message.partition,
                    "offset": message.offset,
                    "reason": (
                        f"Missing required fields: {missing_fields}"
                    ),
                    "event": event
                })

                continue

            # --------------------------------------
            # NORMALIZE TIMESTAMP
            # --------------------------------------

            if not normalize_event_timestamp(event):

                invalid_events.append({
                    "topic": message.topic,
                    "partition": message.partition,
                    "offset": message.offset,
                    "reason": "Invalid event_timestamp",
                    "event": event
                })

                continue

            # --------------------------------------
            # NORMALIZE STATUS
            # --------------------------------------

            if event.get("status") is not None:

                event["status"] = str(
                    event["status"]
                ).strip().upper()

            # --------------------------------------
            # NORMALIZE BOOLEAN FIELDS
            # --------------------------------------

            normalize_boolean_fields(event)

            valid_events.append((message, event))

    # ------------------------------------------
    # ENRICH VALID EVENTS
    # ------------------------------------------

    if valid_events:

        enrich_events(valid_events)

    # ------------------------------------------
    # ELASTICSEARCH INDEXING
    # ------------------------------------------

    actions = []

    for message, event in valid_events:

        document_id = (
            f"{message.topic}-{event['event_id']}"
        )

        actions.append({
            "_index": ES_INDEX,
            "_id": document_id,
            "_source": event
        })

    if actions:

        success, errors = helpers.bulk(
            es,
            actions,
            raise_on_error=False,
            raise_on_exception=False
        )

        if errors:

            print("\n========== ELASTICSEARCH ERRORS ==========")

            for error in errors[:5]:
                print(error)

            raise RuntimeError(
                f"{len(errors)} Elasticsearch operations failed. "
                "Kafka offsets were not committed."
            )

    else:

        success = 0

    # ------------------------------------------
    # SAVE VALID JSONL OUTPUT
    # ------------------------------------------

    append_jsonl_safely(
        OUTPUT_FILE,
        [
            event
            for message, event in valid_events
        ]
    )

    # ------------------------------------------
    # SAVE INVALID JSONL OUTPUT
    # ------------------------------------------

    append_jsonl_safely(
        FAILED_FILE,
        invalid_events
    )

    # ------------------------------------------
    # COMMIT OFFSETS
    # ------------------------------------------

    # Commit only after Elasticsearch indexing
    # and both JSONL writes have succeeded.

    consumer.commit()

    # ------------------------------------------
    # UPDATE STATISTICS
    # ------------------------------------------

    statistics["valid"] += len(valid_events)

    statistics["invalid"] += len(invalid_events)

    statistics["indexed"] += success

    for message, event in valid_events:

        statistics["topics"][message.topic] += 1

    for invalid in invalid_events:

        statistics["topics"][invalid["topic"]] += 1

    print(
        f"Received: {statistics['received']} | "
        f"Valid: {statistics['valid']} | "
        f"Invalid: {statistics['invalid']} | "
        f"Indexed: {statistics['indexed']}"
    )

    print("Topic counts:")

    for topic in TOPICS:

        print(
            f"  {topic}: {statistics['topics'][topic]}"
        )

    print(f"Latest batch indexed: {success}\n")


# ==================================================
# 5. AIRFLOW BATCH CONSUMER
# ==================================================

def main():

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    consumer = None

    es = Elasticsearch(ES_URL)

    statistics = {
        "received": 0,
        "valid": 0,
        "invalid": 0,
        "indexed": 0,
        "topics": Counter()
    }

    try:

        # ------------------------------------------
        # ELASTICSEARCH CONNECTION
        # ------------------------------------------

        if not es.ping():

            raise RuntimeError(
                "Elasticsearch is not reachable."
            )

        print("Connected to Elasticsearch:", ES_URL)

        # ------------------------------------------
        # KAFKA CONNECTION
        # ------------------------------------------

        consumer = KafkaConsumer(
            *TOPICS,

            bootstrap_servers=KAFKA_SERVER,

            auto_offset_reset="earliest",

            enable_auto_commit=False,

            group_id=CONSUMER_GROUP,

            max_poll_records=BATCH_SIZE,

            value_deserializer=lambda value: json.loads(
                value.decode("utf-8")
            )
        )

        print("\n========== VYNELIXAI BATCH CONSUMER ==========")

        print("Kafka:", KAFKA_SERVER)

        print("Topics:", TOPICS)

        print("Consumer group:", CONSUMER_GROUP)

        print("Elasticsearch index:", ES_INDEX)

        print("Idle timeout:", IDLE_TIMEOUT_SECONDS, "seconds")

        print("\nWaiting for available Kafka messages...")

        last_message_time = time.monotonic()

        # ------------------------------------------
        # CONSUME UNTIL IDLE TIMEOUT
        # ------------------------------------------

        while True:

            messages = consumer.poll(
                timeout_ms=POLL_TIMEOUT_MS,
                max_records=BATCH_SIZE
            )

            has_records = any(
                records
                for records in messages.values()
            )

            if not has_records:

                idle_time = (
                    time.monotonic() - last_message_time
                )

                if idle_time >= IDLE_TIMEOUT_SECONDS:

                    print(
                        "\nNo new Kafka messages received "
                        "during the idle timeout."
                    )

                    break

                continue

            last_message_time = time.monotonic()

            process_batch(
                consumer,
                es,
                messages,
                statistics
            )

        # ------------------------------------------
        # REFRESH ELASTICSEARCH
        # ------------------------------------------

        if statistics["indexed"] > 0:

            es.indices.refresh(index=ES_INDEX)

        print("\nKafka batch consumption completed.")

    except Exception as error:

        print("\nKafka consumer failed:", str(error))

        raise

    finally:

        print("\n========== CONSUMER SUMMARY ==========")

        print("Total received:", statistics["received"])

        print("Valid events:", statistics["valid"])

        print("Invalid events:", statistics["invalid"])

        print("Indexed events:", statistics["indexed"])

        print("\nTopic counts:")

        for topic in TOPICS:

            print(
                f"{topic}: {statistics['topics'][topic]}"
            )

        print("\nElasticsearch index:", ES_INDEX)

        print("Valid output:", OUTPUT_FILE)

        print("Invalid output:", FAILED_FILE)

        if OUTPUT_FILE.exists():

            print(
                "Valid output size:",
                OUTPUT_FILE.stat().st_size,
                "bytes"
            )

        if consumer is not None:

            consumer.close()

            print("Kafka connection closed.")

        es.close()

        print("Elasticsearch connection closed.")


# ==================================================
# 6. RUN
# ==================================================

if __name__ == "__main__":

    main()
