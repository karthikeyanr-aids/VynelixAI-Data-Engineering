
import os
from pathlib import Path

import pandas as pd
from elasticsearch import Elasticsearch, helpers


# ==================================================
# 1. CONFIGURATION
# ==================================================

PROJECT_DIR = Path(__file__).resolve().parent.parent

INPUT_FILE = (
    PROJECT_DIR
    / "output"
    / "processed_events.csv"
)

ELASTICSEARCH_URL = os.getenv(
    "ELASTICSEARCH_URL",
    "http://localhost:9200"
)

INDEX_NAME = "vynelix-events"


# ==================================================
# 2. CONNECT TO ELASTICSEARCH
# ==================================================

def create_connection():

    es = Elasticsearch(
        ELASTICSEARCH_URL,
        request_timeout=120
    )

    if not es.ping():
        raise ConnectionError(
            "Elasticsearch connection failed!"
        )

    print("Connected to Elasticsearch!")
    print("URL:", ELASTICSEARCH_URL)

    return es


# ==================================================
# 3. CREATE INDEX
# ==================================================

def create_index(es):

    mapping = {
        "properties": {
            "event_id": {"type": "keyword"},
            "execution_id": {"type": "keyword"},
            "event_timestamp": {
                "type": "date",
                "format": (
                    "yyyy-MM-dd HH:mm:ss"
                    "||strict_date_optional_time"
                    "||epoch_millis"
                )
            },
            "pipeline_name": {"type": "keyword"},
            "source_service": {"type": "keyword"},
            "event_type": {"type": "keyword"},
            "status": {"type": "keyword"},
            "log_level": {"type": "keyword"},
            "message": {"type": "text"},
            "error_type": {"type": "keyword"},
            "duration_seconds": {"type": "float"},
            "expected_duration_seconds": {"type": "float"},
            "records_in": {"type": "long"},
            "records_out": {"type": "long"},
            "quality_issue": {"type": "keyword"},
            "environment": {"type": "keyword"},
            "host": {"type": "keyword"},
            "is_failed": {"type": "boolean"},
            "is_slow": {"type": "boolean"},
            "has_quality_issue": {"type": "boolean"}
        }
    }

    if not es.indices.exists(index=INDEX_NAME):

        es.indices.create(
            index=INDEX_NAME,
            mappings=mapping
        )

        print("Index created:", INDEX_NAME)

    else:
        print("Index already exists:", INDEX_NAME)


# ==================================================
# 4. GENERATE ELASTICSEARCH DOCUMENTS
# ==================================================

def generate_actions(df):

    for record in df.to_dict(orient="records"):

        document = {}

        for key, value in record.items():

            if pd.isna(value):
                document[key] = None

            elif hasattr(value, "item"):
                document[key] = value.item()

            else:
                document[key] = value

        event_id = document.get("event_id")

        if event_id is None:
            raise ValueError(
                "Event found without event_id."
            )

        yield {
            "_index": INDEX_NAME,
            "_id": str(event_id),
            "_source": document
        }


# ==================================================
# 5. INDEX DATA
# ==================================================

def index_data(es):

    if not INPUT_FILE.exists():
        raise FileNotFoundError(
            f"Processed file not found: {INPUT_FILE}"
        )

    print("Reading:", INPUT_FILE)

    df = pd.read_csv(INPUT_FILE)

    print("Records found:", len(df))

    if df.empty:
        raise ValueError(
            "Processed dataset is empty."
        )

    if "event_id" not in df.columns:
        raise ValueError(
            "event_id column is missing."
        )

    # Reject null and duplicate IDs in this batch.
    if df["event_id"].isna().any():
        raise ValueError(
            "Some records have missing event_id values."
        )

    if df["event_id"].duplicated().any():
        raise ValueError(
            "Duplicate event_id values found in processed data."
        )

    # Rebuild the index to provide a clean snapshot.
    if es.indices.exists(index=INDEX_NAME):
        es.indices.delete(index=INDEX_NAME)
        print("Previous index deleted.")

    create_index(es)

    success, errors = helpers.bulk(
        es,
        generate_actions(df),
        chunk_size=1000,
        request_timeout=120,
        raise_on_error=False
    )

    print("\n========== INDEXING SUMMARY ==========")
    print("Total input records:", len(df))
    print("Successfully indexed:", success)
    print("Failed documents:", len(errors))

    if errors:

        print("\nFirst 5 indexing errors:")

        for error in errors[:5]:
            print(error)

        raise RuntimeError(
            f"Elasticsearch failed to index {len(errors)} documents."
        )

    # Refresh index before counting
    es.indices.refresh(index=INDEX_NAME)

    result = es.count(index=INDEX_NAME)

    print("Total documents in index:", result["count"])

    if result["count"] != len(df):
        raise RuntimeError(
            "Elasticsearch document count does not match input count."
        )

    print("\nElasticsearch indexing completed successfully!")


# ==================================================
# 6. MAIN FUNCTION
# ==================================================

def main():

    print("\n========== VYNELIXAI ELASTICSEARCH INDEXING ==========")

    es = None

    try:

        es = create_connection()

        index_data(es)

    except Exception as error:

        print("Elasticsearch indexing failed:", str(error))
        raise

    finally:

        if es is not None:
            es.close()
            print("Elasticsearch connection closed.")


if __name__ == "__main__":
    main()
