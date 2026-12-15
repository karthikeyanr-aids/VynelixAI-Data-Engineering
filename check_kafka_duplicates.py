
import json
from collections import Counter

from kafka import KafkaConsumer, TopicPartition

TOPIC = "pipeline-events"

consumer = KafkaConsumer(
    bootstrap_servers="localhost:9092",
    enable_auto_commit=False,
    consumer_timeout_ms=10000
)

partitions = consumer.partitions_for_topic(TOPIC)

if not partitions:
    print("Topic not found or has no partitions.")
    consumer.close()
    raise SystemExit

topic_partitions = [
    TopicPartition(TOPIC, partition)
    for partition in partitions
]

consumer.assign(topic_partitions)
consumer.seek_to_beginning()

event_ids = Counter()
total_messages = 0
missing_ids = 0

print("Checking Kafka messages...")

for message in consumer:
    total_messages += 1

    try:
        event = json.loads(message.value.decode("utf-8"))
        event_id = event.get("event_id")

        if event_id:
            event_ids[event_id] += 1
        else:
            missing_ids += 1

    except Exception:
        missing_ids += 1

consumer.close()

duplicate_ids = {
    event_id: count
    for event_id, count in event_ids.items()
    if count > 1
}

print("\n========== DUPLICATE REPORT ==========")
print("Total Kafka messages:", total_messages)
print("Unique event IDs:", len(event_ids))
print("Duplicate event IDs:", len(duplicate_ids))
print("Messages without valid event IDs:", missing_ids)
print("Extra duplicate messages:", sum(c - 1 for c in duplicate_ids.values()))

print("\nSample duplicate event IDs:")

for event_id, count in list(duplicate_ids.items())[:10]:
    print(event_id, "->", count, "occurrences")
