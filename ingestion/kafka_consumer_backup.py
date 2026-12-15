
import json
import os
from pathlib import Path

from kafka import KafkaConsumer
from elasticsearch import Elasticsearch, helpers

PROJECT_DIR = Path(__file__).resolve().parent.parent
OUTPUT_DIR = PROJECT_DIR / "output"
OUTPUT_FILE = OUTPUT_DIR / "kafka_events.jsonl"

KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

TOPIC = "pipeline-events"

ES_URL = "http://localhost:9200"
ES_INDEX = "vynelix-kafka-events"

REQUIRED_FIELDS = [
    "event_id",
    "execution_id",
    "event_timestamp",
    "pipeline_name",
    "status"
]

BATCH_SIZE = 1000
MAX_IDLE_POLLS = 10

received = 0
valid = 0
invalid = 0
indexed = 0
failed = 0
idle_polls = 0

consumer = None
es = Elasticsearch(ES_URL)
actions = []

try:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    if not es.ping():
        raise RuntimeError("Elasticsearch is not reachable.")

    print("Connected to Elasticsearch:", ES_URL)

    consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_SERVER,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    group_id=None,
    value_deserializer=lambda value: json.loads(
        value.decode("utf-8")
    )
)

    print("Kafka consumer started.")
    print("Topic:", TOPIC)
    print("Elasticsearch index:", ES_INDEX)

    with OUTPUT_FILE.open("w", encoding="utf-8") as file:

        while idle_polls < MAX_IDLE_POLLS:

            messages = consumer.poll(timeout_ms=1000)

            if not messages:
                idle_polls += 1
                continue

            idle_polls = 0

            for records in messages.values():
                for message in records:

                    received += 1
                    event = message.value

                    if not isinstance(event, dict):
                        invalid += 1
                        continue

                    missing = [
                        field for field in REQUIRED_FIELDS
                        if event.get(field) is None
                    ]

                    if missing:
                        invalid += 1
                        continue

                    valid += 1

                    file.write(
                        json.dumps(event, ensure_ascii=False) + "\n"
                    )

                    actions.append({
                        "_index": ES_INDEX,
                        "_id": str(event["event_id"]),
                        "_source": event
                    })

                    if len(actions) >= BATCH_SIZE:
                        success, errors = helpers.bulk(
                            es,
                            actions,
                            raise_on_error=False,
                            raise_on_exception=False
                        )

                        indexed += success
                        failed += len(errors)
                        actions.clear()

                        print(
                            f"Received: {received}, "
                            f"Valid: {valid}, "
                            f"Invalid: {invalid}, "
                            f"Indexed: {indexed}, "
                            f"Failed: {failed}"
                        )

        if actions:
            success, errors = helpers.bulk(
                es,
                actions,
                raise_on_error=False,
                raise_on_exception=False
            )

            indexed += success
            failed += len(errors)

    if received == 0:
        raise RuntimeError("No Kafka messages received.")

    es.indices.refresh(index=ES_INDEX)

    print("\n========== KAFKA CONSUMER SUMMARY ==========")
    print("Total received:", received)
    print("Valid events:", valid)
    print("Invalid events:", invalid)
    print("Indexed events:", indexed)
    print("Failed indexing:", failed)
    print("Elasticsearch index:", ES_INDEX)
    print("Output file:", OUTPUT_FILE)
    print("File size:", OUTPUT_FILE.stat().st_size, "bytes")

    if failed > 0 or invalid > 0:
        raise RuntimeError("Some events failed validation or indexing.")

    print("Kafka to Elasticsearch transfer completed successfully.")

except Exception as error:
    print("Kafka consumer failed:", str(error))
    raise

finally:
    if consumer is not None:
        consumer.close()
        print("Kafka consumer connection closed.")

    es.close()
