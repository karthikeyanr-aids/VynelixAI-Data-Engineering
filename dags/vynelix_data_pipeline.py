
import json
import os
import subprocess
from pathlib import Path
from datetime import timedelta

import pendulum

from airflow.sdk import dag, task
from airflow.utils.trigger_rule import TriggerRule

PROJECT_DIR = Path("/opt/vynelix")
OUTPUT_DIR = PROJECT_DIR / "output"
PRODUCER_RESULT = OUTPUT_DIR / "producer_result.json"
SOURCE_FILE = PROJECT_DIR / "data" / "vynelix_dummy_operational_dataset_100k.csv"
PYTHON = "python"
KAFKA_CONSUMER_GROUP = "vynelix-es-consumer-v2"

PIPELINE_ENV = os.environ.copy()
PIPELINE_ENV.update({
    "KAFKA_BOOTSTRAP_SERVERS": "kafka:29092",
    "PGHOST": "vynelix-postgres",
    "PGPORT": "5432",
    "PGDATABASE": "vynelix",
    "PGUSER": "vynelix",
    "PGPASSWORD": "vynelix123",
    "ES_URL": "http://vynelix-elasticsearch:9200",
    "ELASTICSEARCH_URL": "http://vynelix-elasticsearch:9200",
})

def run_script(script_path):
    script_path = PROJECT_DIR / script_path
    if not script_path.exists():
        raise FileNotFoundError(f"Script not found: {script_path}")
    print(f"Executing: {script_path}")
    result = subprocess.run(
        [PYTHON, str(script_path)],
        cwd=str(PROJECT_DIR),
        env=PIPELINE_ENV,
        capture_output=True,
        text=True,
        timeout=3600,
    )
    if result.stdout:
        print(result.stdout)
    if result.stderr:
        print(result.stderr)
    if result.returncode != 0:
        raise RuntimeError(
            f"Script failed: {script_path.name}\n"
            f"Exit code: {result.returncode}"
        )
    print(f"Successfully completed: {script_path.name}")

@dag(
    dag_id="vynelix_data_pipeline",
    description="VynelixAI Data Engineering Pipeline using Airflow, Kafka, Elasticsearch, PySpark and PostgreSQL",
    start_date=pendulum.datetime(2026, 12, 11, tz="Asia/Kolkata"),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "vynelix",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["vynelix", "data-engineering", "kafka", "elasticsearch", "pyspark"],
)
def vynelix_data_pipeline():

    @task
    def validate_dataset():
        print("Validating source dataset...")
        if not SOURCE_FILE.exists():
            raise FileNotFoundError(f"Source CSV not found: {SOURCE_FILE}")
        if SOURCE_FILE.stat().st_size == 0:
            raise ValueError("Source CSV is empty.")
        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        print(f"Dataset found: {SOURCE_FILE}")
        print(f"Dataset size: {SOURCE_FILE.stat().st_size} bytes")
        return True

    @task
    def kafka_producer():
        print("Starting Kafka Producer...")
        if PRODUCER_RESULT.exists():
            PRODUCER_RESULT.unlink()
        run_script("ingestion/kafka_producer.py")
        if not PRODUCER_RESULT.exists():
            raise FileNotFoundError("Producer result file was not created.")
        with open(PRODUCER_RESULT, "r", encoding="utf-8") as file:
            result = json.load(file)
        if result.get("status") != "SUCCESS":
            raise RuntimeError(f"Kafka Producer failed: {result}")
        print("Producer result:")
        print(json.dumps(result, indent=4))
        return result

    @task.branch
    def check_new_records():
        if not PRODUCER_RESULT.exists():
            raise FileNotFoundError(f"Producer result not found: {PRODUCER_RESULT}")
        with open(PRODUCER_RESULT, "r", encoding="utf-8") as file:
            result = json.load(file)
        if result.get("status") != "SUCCESS":
            raise RuntimeError("Producer did not complete successfully.")
        new_records = int(result.get("new_records", 0))
        print(f"New CSV records: {new_records}")

        from kafka import KafkaConsumer, TopicPartition

        probe = KafkaConsumer(
            bootstrap_servers="kafka:29092",
            group_id=KAFKA_CONSUMER_GROUP,
            enable_auto_commit=False,
        )
        total_lag = 0
        try:
            partitions = []
            for topic in ["pipeline-events", "application-logs", "quality-events"]:
                topic_partitions = probe.partitions_for_topic(topic)
                if topic_partitions is None:
                    raise RuntimeError(f"Could not retrieve partitions for {topic}")
                for partition in topic_partitions:
                    partitions.append(TopicPartition(topic, partition))
            if partitions:
                end_offsets = probe.end_offsets(partitions)
                print("\nKafka partition lag:")
                for tp in partitions:
                    committed_offset = probe.committed(tp)
                    latest_offset = end_offsets[tp]
                    if committed_offset is None:
                        committed_offset = 0
                    lag = max(latest_offset - committed_offset, 0)
                    total_lag += lag
                    print(
                        f"{tp.topic} | Partition {tp.partition} | "
                        f"Committed: {committed_offset} | "
                        f"Latest: {latest_offset} | Lag: {lag}"
                    )
        finally:
            probe.close()

        print(f"\nTotal Kafka lag: {total_lag}")
        if new_records > 0 or total_lag > 0:
            print("New records or pending Kafka messages found. Running Kafka Consumer.")
            return "kafka_consumer"
        print("No new CSV records and no Kafka lag. Skipping processing and going to summary.")
        return "pipeline_summary"

    @task
    def kafka_consumer():
        print("Starting Kafka Consumer...")
        run_script("ingestion/kafka_consumer.py")
        print("Kafka Consumer completed successfully.")

    @task
    def pyspark_processing():
        print("Starting PySpark processing...")
        run_script("processing/process_events.py")
        print("PySpark processing completed successfully.")

    @task
    def postgres_loading():
        print("Loading processed data into PostgreSQL...")
        run_script("database/load_to_postgres.py")
        print("PostgreSQL loading completed successfully.")

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def pipeline_summary():
        print("VYNELIXAI PIPELINE SUMMARY")
        if PRODUCER_RESULT.exists():
            with open(PRODUCER_RESULT, "r", encoding="utf-8") as file:
                result = json.load(file)
            print(f"Producer status: {result.get('status')}")
            print(f"New records: {result.get('new_records', 0)}")
            print("Topic counts: " + json.dumps(result.get("topic_counts", {})))
        else:
            print("Producer result file not found.")

        expected_files = [
            "kafka_events.jsonl",
            "processed_events.csv",
            "failed_events.csv",
            "quality_issues.csv",
            "slow_events.csv",
            "application_logs.csv",
            "quality_topic_events.csv",
        ]
        print("\nOutput file status:")
        for filename in expected_files:
            file_path = OUTPUT_DIR / filename
            if file_path.exists():
                print(f"{filename}: Available ({file_path.stat().st_size} bytes)")
            else:
                print(f"{filename}: Not available")
        print("\nPipeline summary completed.")

    validation = validate_dataset()
    producer = kafka_producer()
    branch = check_new_records()
    consumer = kafka_consumer()
    processing = pyspark_processing()
    postgres = postgres_loading()
    summary = pipeline_summary()

    validation >> producer >> branch
    branch >> consumer >> processing >> postgres >> summary
    branch >> summary

vynelix_data_pipeline()
