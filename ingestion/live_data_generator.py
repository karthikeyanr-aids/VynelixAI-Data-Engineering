
import csv
import json
import os
import random
import re
import time
import uuid

from pathlib import Path
from datetime import datetime, timezone, timedelta

from kafka import KafkaProducer


PROJECT_DIR = Path(__file__).resolve().parent.parent

CSV_FILE = (
    PROJECT_DIR
    / "data"
    / "vynelix_dummy_operational_dataset_100k.csv"
)

OUTPUT_DIR = PROJECT_DIR / "output"
EVENT_ID_CHECKPOINT = OUTPUT_DIR / "live_event_id_checkpoint.txt"

# EVT0100000 already exists in your database, so the next ID is EVT0100001.
# This value also prevents the generator from reusing IDs if the checkpoint
# file does not exist yet.
INITIAL_LAST_EVENT_NUMBER = 100000

event_id_counter = INITIAL_LAST_EVENT_NUMBER

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092"
)

INTERVAL_SECONDS = 600

PIPELINE_TOPIC = "pipeline-events"
LOG_TOPIC = "application-logs"
QUALITY_TOPIC = "quality-events"

LOG_LEVELS = {"ERROR", "WARNING", "CRITICAL"}
EXCLUDED_QUALITY_VALUES = {"", "NONE", "NOT_CHECKED", "FALSE"}

PIPELINES = [
    "sales_pipeline",
    "customer_pipeline",
    "payment_pipeline",
    "inventory_pipeline"
]

SOURCE_SERVICES = {
    "sales_pipeline": "sales-api",
    "customer_pipeline": "customer-api",
    "payment_pipeline": "payment-service",
    "inventory_pipeline": "inventory-service"
}

SCENARIOS = [
    "healthy",
    "slow",
    "missing_values",
    "duplicate_records",
    "schema_change",
    "failed"
]

SCENARIO_WEIGHTS = [40, 15, 15, 10, 10, 10]


def initialize_event_id_counter():
    """Resume sequential EVT IDs without reusing an existing ID."""
    global event_id_counter

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    highest_number = INITIAL_LAST_EVENT_NUMBER

    # Find the highest EVT number in the original dummy dataset.
    if not CSV_FILE.exists():
        raise FileNotFoundError(f"Dataset not found: {CSV_FILE}")

    with CSV_FILE.open("r", newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)
        for row in reader:
            event_id = str(row.get("event_id", "")).strip()
            match = re.fullmatch(r"EVT(\d+)", event_id)
            if match:
                highest_number = max(highest_number, int(match.group(1)))

    # Resume from the saved counter after a restart.
    if EVENT_ID_CHECKPOINT.exists():
        saved_value = EVENT_ID_CHECKPOINT.read_text(encoding="utf-8").strip()
        if saved_value:
            try:
                highest_number = max(highest_number, int(saved_value))
            except ValueError as exc:
                raise ValueError(
                    f"Invalid Event ID checkpoint: {EVENT_ID_CHECKPOINT}"
                ) from exc

    event_id_counter = highest_number
    print(f"Next Event ID: EVT{event_id_counter + 1:07d}")


def generate_event_id():
    """Generate and persist the next sequential Event ID."""
    global event_id_counter

    event_id_counter += 1
    event_id = f"EVT{event_id_counter:07d}"

    # Write atomically so an interrupted write does not corrupt the checkpoint.
    temporary_file = EVENT_ID_CHECKPOINT.with_suffix(".tmp")
    temporary_file.write_text(str(event_id_counter), encoding="utf-8")
    temporary_file.replace(EVENT_ID_CHECKPOINT)

    return event_id


def load_template():

    if not CSV_FILE.exists():
        raise FileNotFoundError(
            f"Dataset not found: {CSV_FILE}"
        )

    with CSV_FILE.open(
        "r",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        reader = csv.DictReader(file)

        if not reader.fieldnames:
            raise ValueError("CSV header is missing")

        template = next(reader, None)

    if not template:
        raise ValueError("Dataset is empty")

    required_fields = [
        "event_id",
        "execution_id",
        "event_timestamp",
        "pipeline_name",
        "source_service",
        "event_type",
        "status",
        "log_level",
        "message",
        "error_type",
        "duration_seconds",
        "expected_duration_seconds",
        "records_in",
        "records_out",
        "quality_issue",
        "missing_value_count",
        "duplicate_record_count",
        "schema_changed",
        "expected_record_count",
        "schema_version",
        "environment",
        "host",
        "retry_count",
        "status_note"
    ]

    for field in required_fields:
        if field not in template:
            raise ValueError(
                f"Required CSV field missing: {field}"
            )

    print("Dataset schema validated")

    return template


def create_record(
    template,
    execution_id,
    pipeline_name,
    timestamp,
    event_type,
    status,
    message,
    records_in,
    expected_records,
    duration,
    expected_duration,
    log_level="INFO",
    quality_issue="NONE",
    missing_count=0,
    duplicate_count=0,
    schema_changed=False,
    error_type="NONE",
    status_note="NORMAL",
    records_out=None
):

    record = template.copy()

    record["event_id"] = generate_event_id()
    record["execution_id"] = execution_id
    record["event_timestamp"] = timestamp.isoformat()

    record["pipeline_name"] = pipeline_name
    record["source_service"] = SOURCE_SERVICES[pipeline_name]

    record["event_type"] = event_type
    record["status"] = status
    record["log_level"] = log_level
    record["message"] = message
    record["error_type"] = error_type

    record["duration_seconds"] = duration
    record["expected_duration_seconds"] = expected_duration

    record["records_in"] = records_in

    if records_out is None:
        records_out = records_in

    record["records_out"] = records_out

    record["quality_issue"] = quality_issue
    record["missing_value_count"] = missing_count
    record["duplicate_record_count"] = duplicate_count
    record["schema_changed"] = schema_changed

    record["expected_record_count"] = expected_records

    record["retry_count"] = 0
    record["status_note"] = status_note

    return record


def get_topics(record):

    selected_topics = [PIPELINE_TOPIC]

    log_level = str(
        record.get("log_level", "")
    ).strip().upper()

    if log_level in LOG_LEVELS:
        selected_topics.append(LOG_TOPIC)

    quality_issue = str(
        record.get("quality_issue", "")
    ).strip().upper()

    has_quality_issue = (
        quality_issue not in EXCLUDED_QUALITY_VALUES
    )

    has_quality_flag = str(
        record.get("schema_changed", "")
    ).strip().lower() in {"true", "yes", "1"}

    has_quality_counts = any(
        int(record.get(field, 0) or 0) > 0
        for field in [
            "missing_value_count",
            "duplicate_record_count"
        ]
    )

    if (
        has_quality_issue
        or has_quality_flag
        or has_quality_counts
    ):
        selected_topics.append(QUALITY_TOPIC)

    return selected_topics


def generate_execution(template):

    pipeline_name = random.choice(PIPELINES)
    scenario = random.choices(
        SCENARIOS,
        weights=SCENARIO_WEIGHTS,
        k=1
    )[0]

    execution_id = f"RUN-{uuid.uuid4().hex[:12].upper()}"

    start_time = datetime.now(timezone.utc)

    expected_records = random.randint(5000, 15000)
    records_in = expected_records

    expected_duration = random.randint(60, 120)

    actual_duration = random.randint(30, 100)

    if scenario == "slow":
        actual_duration = random.randint(
            int(expected_duration * 1.6),
            int(expected_duration * 2.5)
        )

    elif scenario == "failed":
        actual_duration = random.randint(10, 60)

    elif scenario == "healthy":
        actual_duration = min(
            actual_duration,
            expected_duration
        )

    records = []

    records.append(
        create_record(
            template,
            execution_id,
            pipeline_name,
            start_time,
            "PIPELINE_EXECUTION",
            "RUNNING",
            f"{pipeline_name} execution started",
            records_in,
            expected_records,
            0,
            expected_duration,
            status_note="STARTED"
        )
    )

    if scenario == "slow":

        records.append(
            create_record(
                template,
                execution_id,
                pipeline_name,
                start_time + timedelta(seconds=2),
                "APPLICATION_LOG",
                "RUNNING",
                f"{pipeline_name} is taking longer than expected",
                records_in,
                expected_records,
                actual_duration,
                expected_duration,
                log_level="WARNING",
                status_note="SLOW_EXECUTION"
            )
        )

    elif scenario in [
        "missing_values",
        "duplicate_records",
        "schema_change"
    ]:

        quality_issue = scenario

        missing_count = 0
        duplicate_count = 0
        schema_changed = False

        if scenario == "missing_values":
            missing_count = random.randint(5, 100)

        elif scenario == "duplicate_records":
            duplicate_count = random.randint(5, 80)

        elif scenario == "schema_change":
            schema_changed = True

        records.append(
            create_record(
                template,
                execution_id,
                pipeline_name,
                start_time + timedelta(seconds=2),
                "DATA_QUALITY",
                "RUNNING",
                f"Data quality check detected {quality_issue}",
                records_in,
                expected_records,
                actual_duration,
                expected_duration,
                quality_issue=quality_issue,
                missing_count=missing_count,
                duplicate_count=duplicate_count,
                schema_changed=schema_changed,
                status_note="QUALITY_ISSUE"
            )
        )

        records.append(
            create_record(
                template,
                execution_id,
                pipeline_name,
                start_time + timedelta(seconds=3),
                "APPLICATION_LOG",
                "RUNNING",
                f"Warning: {quality_issue} detected in {pipeline_name}",
                records_in,
                expected_records,
                actual_duration,
                expected_duration,
                log_level="WARNING",
                status_note="QUALITY_WARNING"
            )
        )

    elif scenario == "failed":

        records.append(
            create_record(
                template,
                execution_id,
                pipeline_name,
                start_time + timedelta(seconds=2),
                "APPLICATION_LOG",
                "FAILED",
                f"{pipeline_name} failed because of a simulated service error",
                records_in,
                expected_records,
                actual_duration,
                expected_duration,
                log_level="ERROR",
                error_type="SERVICE_ERROR",
                status_note="APPLICATION_ERROR"
            )
        )

        records.append(
            create_record(
                template,
                execution_id,
                pipeline_name,
                start_time + timedelta(seconds=3),
                "PIPELINE_EXECUTION",
                "FAILED",
                f"{pipeline_name} execution failed",
                records_in,
                expected_records,
                actual_duration,
                expected_duration,
                log_level="ERROR",
                error_type="SERVICE_ERROR",
                status_note="FAILED",
                records_out=0
            )
        )

        return execution_id, pipeline_name, scenario, records

    records.append(
        create_record(
            template,
            execution_id,
            pipeline_name,
            start_time + timedelta(seconds=5),
            "PIPELINE_EXECUTION",
            "SUCCESS",
            f"{pipeline_name} execution completed",
            records_in,
            expected_records,
            actual_duration,
            expected_duration,
            status_note=(
                "SLOW"
                if scenario == "slow"
                else "QUALITY_WARNING"
                if scenario in [
                    "missing_values",
                    "duplicate_records",
                    "schema_change"
                ]
                else "NORMAL"
            ),
            records_out=records_in
        )
    )

    return execution_id, pipeline_name, scenario, records


def publish_execution(producer, records):

    for record in records:

        topics = get_topics(record)

        for topic in topics:

            producer.send(
                topic,
                value=record
            )

            print(
                f"Published {record['event_type']} "
                f"to {topic}"
            )

    producer.flush()


def main():

    template = load_template()

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(
            value
        ).encode("utf-8"),
        acks="all",
        retries=5
    )

    print("\nVynelixAI Live Pipeline Simulator Started")
    print(f"Kafka: {BOOTSTRAP_SERVERS}")
    print("One pipeline execution every 10 minutes")

    try:

        while True:

            execution_id, pipeline_name, scenario, records = (
                generate_execution(template)
            )

            print("\n====================================")
            print(f"Execution ID: {execution_id}")
            print(f"Pipeline: {pipeline_name}")
            print(f"Scenario: {scenario}")
            print(f"Generated events: {len(records)}")
            print("====================================")

            publish_execution(producer, records)

            print("Execution events published successfully")
            print("Waiting 10 minutes for next execution...")

            time.sleep(INTERVAL_SECONDS)

    except KeyboardInterrupt:

        print("\nLive simulator stopped")

    finally:

        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
