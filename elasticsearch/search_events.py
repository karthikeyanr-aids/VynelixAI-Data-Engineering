
import os
from elasticsearch import Elasticsearch

ELASTICSEARCH_URL = os.getenv(
    "ELASTICSEARCH_URL",
    "http://localhost:9200"
)

INDEX = "vynelix-events"

es = Elasticsearch(ELASTICSEARCH_URL)


def check_connection():
    if not es.ping():
        raise ConnectionError(
            f"Cannot connect to Elasticsearch: {ELASTICSEARCH_URL}"
        )

    print("Elasticsearch connected successfully.")


def search_events(title, query):
    print("\n" + "=" * 60)
    print(title)
    print("=" * 60)

    result = es.search(
        index=INDEX,
        query=query,
        size=10,
        track_total_hits=True
    )

    total = result["hits"]["total"]["value"]

    print("Total matching events:", total)
    print("Displaying:", len(result["hits"]["hits"]), "records")

    for hit in result["hits"]["hits"]:
        event = hit["_source"]

        print("\nEvent ID:", event.get("event_id"))
        print("Pipeline:", event.get("pipeline_name"))
        print("Status:", event.get("status"))
        print("Message:", event.get("message"))
        print("Error:", event.get("error_type"))
        print("Slow Execution:", event.get("is_slow"))
        print("Data Quality Issue:", event.get("has_quality_issue"))
        print("Timestamp:", event.get("event_timestamp"))


def failed_pipelines():
    search_events(
        "FAILED PIPELINES",
        {"term": {"status": "FAILED"}}
    )


def slow_executions():
    search_events(
        "SLOW EXECUTIONS",
        {"term": {"is_slow": True}}
    )


def quality_issues():
    search_events(
        "DATA QUALITY ISSUES",
        {"term": {"has_quality_issue": True}}
    )


def search_error_messages():
    keyword = input("Enter error keyword: ").strip()

    if not keyword:
        print("Please enter an error keyword.")
        return

    search_events(
        "ERROR MESSAGE SEARCH",
        {
            "multi_match": {
                "query": keyword,
                "fields": ["message", "error_type"]
            }
        }
    )


def search_pipeline():
    name = input("Enter pipeline name: ").strip()

    if not name:
        print("Please enter a pipeline name.")
        return

    search_events(
        "PIPELINE SEARCH",
        {"term": {"pipeline_name": name}}
    )


def main():
    try:
        check_connection()

        while True:
            print("\n========== VYNELIXAI SEARCH ==========")
            print("1. Failed pipelines")
            print("2. Slow executions")
            print("3. Data quality issues")
            print("4. Search error messages and error types")
            print("5. Search by pipeline name")
            print("6. Exit")

            choice = input("Choose an option: ").strip()

            try:
                if choice == "1":
                    failed_pipelines()
                elif choice == "2":
                    slow_executions()
                elif choice == "3":
                    quality_issues()
                elif choice == "4":
                    search_error_messages()
                elif choice == "5":
                    search_pipeline()
                elif choice == "6":
                    print("Exiting VynelixAI Search.")
                    break
                else:
                    print("Invalid option!")

            except Exception as error:
                print("Search failed:", error)

    except Exception as error:
        print("Elasticsearch error:", error)

    finally:
        es.close()


if __name__ == "__main__":
    main()
