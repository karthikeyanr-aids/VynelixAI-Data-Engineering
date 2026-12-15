
import csv
from pathlib import Path
from datetime import datetime, timezone
from uuid import uuid4

csv_file = Path(
    r"D:\data engineering\data\vynelix_dummy_operational_dataset_100k.csv"
)

with csv_file.open(
    "r",
    encoding="utf-8-sig",
    newline=""
) as file:
    reader = csv.DictReader(file)
    columns = reader.fieldnames

test_event = {
    "event_id": "TEST-" + str(uuid4()),
    "execution_id": "TEST-EXEC-001",
    "event_timestamp": datetime.now(timezone.utc).isoformat(),
    "pipeline_name": "test_pipeline",
    "source_service": "vynelix_test",
    "event_type": "pipeline_execution",
    "status": "SUCCESS",
    "log_level": "INFO",
    "message": "Testing automatic CSV event detection",
    "error_type": "",
    "duration_seconds": 25,
    "expected_duration_seconds": 60,
    "records_in": 1000,
    "records_out": 1000,
    "quality_issue": "false",
    "missing_value_count": 0,
    "duplicate_record_count": 0,
    "schema_changed": "false",
    "expected_record_count": 1000,
    "schema_version": "v1",
    "environment": "test",
    "host": "localhost",
    "retry_count": 0,
    "status_note": "Automatic detection test"
}

with csv_file.open(
    "a",
    encoding="utf-8",
    newline=""
) as file:
    writer = csv.DictWriter(
        file,
        fieldnames=columns
    )
    writer.writerow(test_event)

print("Test event appended successfully.")
print("Event ID:", test_event["event_id"])
