
import csv
import io
import json
import os
from pathlib import Path

from kafka import KafkaProducer


# ==================================================
# 1. CONFIGURATION
# ==================================================

PROJECT_DIR = Path(__file__).resolve().parent.parent

CSV_FILE = (
    PROJECT_DIR
    / "data"
    / "vynelix_dummy_operational_dataset_100k.csv"
)

OUTPUT_DIR = PROJECT_DIR / "output"

CHECKPOINT_FILE = OUTPUT_DIR / "producer_checkpoint.json"

RESULT_FILE = OUTPUT_DIR / "producer_result.json"

KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092"
)

PIPELINE_TOPIC = "pipeline-events"
LOG_TOPIC = "application-logs"
QUALITY_TOPIC = "quality-events"

TOPICS = [
    PIPELINE_TOPIC,
    LOG_TOPIC,
    QUALITY_TOPIC
]

BATCH_SIZE = 1000

LOG_LEVELS = {"ERROR", "WARNING", "CRITICAL"}

EXCLUDED_QUALITY_VALUES = {
    "",
    "NONE",
    "NOT_CHECKED",
    "FALSE"
}


# ==================================================
# 2. HELPER FUNCTIONS
# ==================================================

def has_positive_value(record, fields):

    for field in fields:

        try:
            if float(record.get(field) or 0) > 0:
                return True

        except (ValueError, TypeError):
            continue

    return False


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

    has_quality_flag = (
        str(record.get("schema_changed", ""))
        .strip()
        .lower() in {"true", "yes", "1"}
    )

    has_quality_counts = has_positive_value(
        record,
        [
            "missing_value_count",
            "duplicate_record_count",
            "reported_missing_records",
            "reported_duplicate_records"
        ]
    )

    if (
        has_quality_issue
        or has_quality_flag
        or has_quality_counts
    ):
        selected_topics.append(QUALITY_TOPIC)

    return selected_topics


def get_header():

    with CSV_FILE.open("rb") as file:

        header_bytes = file.readline()

        header_offset = file.tell()

    if not header_bytes:
        raise ValueError("CSV file is empty.")

    header = header_bytes.decode(
        "utf-8-sig"
    ).rstrip("\r\n")

    return header, header_offset


# ==================================================
# 3. CHECKPOINT MANAGEMENT
# ==================================================

def save_checkpoint(byte_offset):

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    temp_file = CHECKPOINT_FILE.with_suffix(".tmp")

    with temp_file.open("w", encoding="utf-8") as file:

        json.dump(
            {"byte_offset": byte_offset},
            file,
            indent=4
        )

        file.flush()
        os.fsync(file.fileno())

    os.replace(
        temp_file,
        CHECKPOINT_FILE
    )


def load_checkpoint():

    _, header_offset = get_header()

    if not CHECKPOINT_FILE.exists():

        save_checkpoint(header_offset)

        print("New checkpoint created.")

        return header_offset

    with CHECKPOINT_FILE.open(
        "r",
        encoding="utf-8"
    ) as file:

        checkpoint = json.load(file)

    offset = checkpoint.get("byte_offset")

    if not isinstance(offset, int):
        raise ValueError(
            "Invalid checkpoint: byte_offset is missing."
        )

    if (
        offset < header_offset
        or offset > CSV_FILE.stat().st_size
    ):
        raise ValueError(
            "Invalid checkpoint position. "
            "Checkpoint will not be reset automatically."
        )

    return offset


# ==================================================
# 4. PRODUCER RESULT MANAGEMENT
# ==================================================

def save_producer_result(result):

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    temp_file = RESULT_FILE.with_suffix(".tmp")

    with temp_file.open("w", encoding="utf-8") as file:

        json.dump(
            result,
            file,
            indent=4
        )

        file.flush()
        os.fsync(file.fileno())

    os.replace(
        temp_file,
        RESULT_FILE
    )


# ==================================================
# 5. KAFKA PRODUCER
# ==================================================

class CSVKafkaProducer:

    def __init__(self):

        self.header, _ = get_header()

        self.byte_offset = load_checkpoint()

        self.total_records = 0

        self.topic_counts = {
            topic: 0 for topic in TOPICS
        }

        self.producer = KafkaProducer(

            bootstrap_servers=KAFKA_SERVER,

            value_serializer=lambda value: json.dumps(
                value,
                ensure_ascii=False,
                default=str
            ).encode("utf-8"),

            key_serializer=lambda key: str(key).encode("utf-8"),

            acks="all",

            retries=5,

            max_in_flight_requests_per_connection=1
        )

        for topic in TOPICS:

            if not self.producer.partitions_for(topic):

                self.producer.close()

                raise RuntimeError(
                    f"Kafka topic unavailable: {topic}"
                )

        print("\nVYNELIXAI KAFKA PRODUCER")

        print("Kafka:", KAFKA_SERVER)

        print("Topics:", TOPICS)

        print("Starting byte offset:", self.byte_offset)

    # ----------------------------------------------
    # READ CSV BATCH
    # ----------------------------------------------

    def read_batch(self):

        with CSV_FILE.open("rb") as file:

            file.seek(self.byte_offset)

            lines = []

            for _ in range(BATCH_SIZE):

                line_start = file.tell()

                line = file.readline()

                if not line:
                    break

                if not line.endswith(b"\n"):

                    file.seek(line_start)

                    break

                lines.append(line)

            new_offset = file.tell()

        if not lines:
            return [], self.byte_offset

        csv_text = (
            self.header
            + "\n"
            + b"".join(lines).decode("utf-8")
        )

        reader = csv.DictReader(
            io.StringIO(csv_text)
        )

        records = list(reader)

        return records, new_offset

    # ----------------------------------------------
    # PUBLISH BATCH
    # ----------------------------------------------

    def publish_batch(self, records, new_offset):

        futures = []

        topic_counts = {
            topic: 0 for topic in TOPICS
        }

        for record in records:

            if not record:
                continue

            event_id = str(
                record.get("event_id", "")
            ).strip()

            if not event_id:

                raise ValueError(
                    "CSV record is missing event_id. "
                    "Checkpoint was not advanced."
                )

            selected_topics = get_topics(record)

            for topic in selected_topics:

                event = dict(record)

                if topic == PIPELINE_TOPIC:

                    event["event_category"] = "PIPELINE_EVENT"

                elif topic == LOG_TOPIC:

                    event["event_category"] = (
                        "DERIVED_APPLICATION_LOG"
                    )

                elif topic == QUALITY_TOPIC:

                    event["event_category"] = (
                        "DATA_QUALITY_EVENT"
                    )

                future = self.producer.send(
                    topic,
                    key=event_id,
                    value=event
                )

                futures.append((future, topic))

        # Wait for Kafka acknowledgements.

        for future, topic in futures:

            future.get(timeout=60)

            topic_counts[topic] += 1

        self.producer.flush()

        # Advance checkpoint only after successful publishing.

        save_checkpoint(new_offset)

        self.byte_offset = new_offset

        print(
            f"Batch completed: {len(records)} CSV records | "
            f"Kafka messages: {len(futures)} | "
            f"New offset: {new_offset}"
        )

        return len(records), topic_counts

    # ----------------------------------------------
    # PROCESS ALL NEW ROWS
    # ----------------------------------------------

    def process_new_rows(self):

        while True:

            records, new_offset = self.read_batch()

            if not records:
                break

            record_count, topic_counts = self.publish_batch(
                records,
                new_offset
            )

            self.total_records += record_count

            for topic in TOPICS:

                self.topic_counts[topic] += (
                    topic_counts[topic]
                )

        print("\n========== PRODUCER SUMMARY ==========")

        print(
            "New CSV records published:",
            self.total_records
        )

        print("Kafka topic message counts:")

        for topic, count in self.topic_counts.items():

            print(f"{topic}: {count}")

        print("Final byte offset:", self.byte_offset)

        return self.total_records, self.topic_counts

    # ----------------------------------------------
    # CLOSE PRODUCER
    # ----------------------------------------------

    def close(self):

        if self.producer is not None:

            self.producer.flush()

            self.producer.close()


# ==================================================
# 6. MAIN FUNCTION
# ==================================================

def main():

    result = {
        "status": "FAILED",
        "new_records": 0,
        "topic_counts": {
            topic: 0 for topic in TOPICS
        },
        "byte_offset": None
    }

    csv_producer = None

    try:

        if not CSV_FILE.exists():

            raise FileNotFoundError(
                f"Dataset not found: {CSV_FILE}"
            )

        print(
            "\nStarting VynelixAI Producer in batch mode."
        )

        csv_producer = CSVKafkaProducer()

        total_records, topic_counts = (
            csv_producer.process_new_rows()
        )

        result["new_records"] = total_records

        result["topic_counts"] = dict(topic_counts)

        result["byte_offset"] = csv_producer.byte_offset

        result["status"] = "SUCCESS"

        if total_records == 0:

            print("\nNo new complete CSV records found.")

        else:

            print(
                f"\nSuccessfully published "
                f"{total_records} new CSV records."
            )

        print("Producer batch completed.")

    except Exception:

        if csv_producer is not None:

            result["new_records"] = (
                csv_producer.total_records
            )

            result["topic_counts"] = dict(
                csv_producer.topic_counts
            )

            result["byte_offset"] = (
                csv_producer.byte_offset
            )

        raise

    finally:

        try:

            if csv_producer is not None:

                csv_producer.close()

                print("Kafka producer connection closed.")

        finally:

            save_producer_result(result)

            print("\nProducer result saved:", RESULT_FILE)

            print("Producer process exiting.")


# ==================================================
# 7. RUN
# ==================================================

if __name__ == "__main__":

    main()
