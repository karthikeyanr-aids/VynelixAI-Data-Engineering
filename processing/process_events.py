
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ==================================================
# 1. PROJECT CONFIGURATION
# ==================================================

PROJECT_DIR = Path(__file__).resolve().parent.parent

INPUT_FILE = PROJECT_DIR / "output" / "kafka_events.jsonl"
OUTPUT_DIR = PROJECT_DIR / "output"

EXPECTED_TOPICS = [
    "pipeline-events",
    "application-logs",
    "quality-events",
]

OUTPUT_FILES = [
    "processed_events.csv",
    "failed_events.csv",
    "quality_issues.csv",
    "slow_events.csv",
    "application_logs.csv",
    "quality_topic_events.csv",
]


# ==================================================
# 2. START SPARK
# ==================================================

spark = (
    SparkSession.builder
    .appName("VynelixAI-Operational-Processing")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.debug.maxToStringFields", "100")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


try:

    print("\n========== VYNELIXAI PYSPARK PROCESSING ==========\n")

    # ==================================================
    # 3. VALIDATE INPUT
    # ==================================================

    if not INPUT_FILE.exists():
        raise FileNotFoundError(
            f"Kafka input file not found: {INPUT_FILE}"
        )

    if INPUT_FILE.stat().st_size == 0:
        raise ValueError("Kafka JSONL file is empty.")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    print("Input:", INPUT_FILE)
    print("Input size:", INPUT_FILE.stat().st_size, "bytes")

    # ==================================================
    # 4. READ JSONL
    # ==================================================

    raw_df = (
        spark.read
        .option("inferSchema", True)
        .json(str(INPUT_FILE))
    )

    if "source_topic" not in raw_df.columns:
        raise ValueError(
            "source_topic is missing. "
            "Cannot separate Kafka topics safely."
        )

    # ==================================================
    # 5. SEPARATE ALL THREE TOPICS
    # ==================================================

    topic_dataframes = {}

    for topic in EXPECTED_TOPICS:

        topic_df = raw_df.filter(
            F.col("source_topic") == topic
        )

        count = topic_df.count()

        if count == 0:
            raise ValueError(
                f"No records found for Kafka topic: {topic}"
            )

        topic_dataframes[topic] = topic_df

        print(f"{topic}: {count} records")

    pipeline_df = topic_dataframes["pipeline-events"]
    application_df = topic_dataframes["application-logs"]
    quality_topic_df = topic_dataframes["quality-events"]

    # ==================================================
    # 6. VALIDATE PIPELINE COLUMNS
    # ==================================================

    required_columns = [
        "event_id",
        "execution_id",
        "event_timestamp",
        "pipeline_name",
        "status",
    ]

    missing_columns = [
        column
        for column in required_columns
        if column not in pipeline_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing pipeline columns: {missing_columns}"
        )

    # ==================================================
    # 7. CLEAN PIPELINE DATA
    # ==================================================

    pipeline_df = pipeline_df.withColumn(
        "status",
        F.upper(
            F.trim(F.col("status").cast("string"))
        )
    )

    numeric_columns = [
        "duration_seconds",
        "expected_duration_seconds",
        "records_in",
        "records_out",
        "missing_value_count",
        "duplicate_record_count",
        "expected_record_count",
        "retry_count",
    ]

    for column in numeric_columns:

        if column in pipeline_df.columns:

            pipeline_df = pipeline_df.withColumn(
                column,
                F.col(column).cast("double")
            )

    # ==================================================
    # 8. DETECT DUPLICATE PIPELINE EVENTS
    # ==================================================

    window = Window.partitionBy("event_id")

    pipeline_df = pipeline_df.withColumn(
        "event_id_count",
        F.count("*").over(window)
    )

    pipeline_df = pipeline_df.withColumn(
        "duplicate_event_id",
        F.col("event_id_count") > 1
    )

    # ==================================================
    # 9. DETECT MISSING REQUIRED FIELDS
    # ==================================================

    missing_condition = None

    for column in required_columns:

        condition = (
            F.col(column).isNull()
            |
            (
                F.trim(
                    F.col(column).cast("string")
                ) == ""
            )
        )

        if missing_condition is None:
            missing_condition = condition
        else:
            missing_condition = (
                missing_condition | condition
            )

    pipeline_df = pipeline_df.withColumn(
        "missing_required_field",
        missing_condition
    )

    # ==================================================
    # 10. DETECT FAILED EXECUTIONS
    # ==================================================

    pipeline_df = pipeline_df.withColumn(
        "is_failed",
        F.col("status") == "FAILED"
    )

    # ==================================================
    # 11. DETECT SLOW EXECUTIONS
    # ==================================================

    pipeline_df = pipeline_df.withColumn(
        "is_slow",
        (
            (F.col("expected_duration_seconds") > 0)
            &
            (
                F.col("duration_seconds")
                > F.col("expected_duration_seconds") * 1.5
            )
        )
    )

    # ==================================================
    # 12. DETECT RECORD COUNT ANOMALIES
    # ==================================================

    pipeline_df = pipeline_df.withColumn(
        "record_count_anomaly",
        (
            (F.col("expected_record_count") > 0)
            &
            (
                (
                    F.col("records_out")
                    < F.col("expected_record_count") * 0.8
                )
                |
                (
                    F.col("records_out")
                    > F.col("expected_record_count") * 1.2
                )
            )
        )
    )

    # ==================================================
    # 13. DETECT REPORTED QUALITY ISSUES
    # ==================================================

    pipeline_df = pipeline_df.withColumn(
        "reported_missing_records",
        F.coalesce(
            F.col("missing_value_count"),
            F.lit(0)
        ) > 0
    )

    pipeline_df = pipeline_df.withColumn(
        "reported_duplicate_records",
        F.coalesce(
            F.col("duplicate_record_count"),
            F.lit(0)
        ) > 0
    )

    pipeline_df = pipeline_df.withColumn(
        "schema_change_detected",
        F.lower(
            F.col("schema_changed").cast("string")
        ).isin("true", "1", "yes")
    )

    # ==================================================
    # 14. COMBINE PIPELINE QUALITY CHECKS
    # ==================================================

    pipeline_df = pipeline_df.withColumn(
        "has_quality_issue",
        (
            F.col("missing_required_field")
            |
            F.col("duplicate_event_id")
            |
            F.col("record_count_anomaly")
            |
            F.col("reported_missing_records")
            |
            F.col("reported_duplicate_records")
            |
            F.col("schema_change_detected")
        )
    )

    # ==================================================
    # 15. CREATE PIPELINE OUTPUTS
    # ==================================================

    processed = pipeline_df.drop("event_id_count")

    failed = processed.filter(
        F.col("is_failed")
    )

    slow = processed.filter(
        F.col("is_slow")
    )

    quality = processed.filter(
        F.col("has_quality_issue")
    )

    # ==================================================
    # 16. PREPARE OTHER TOPIC OUTPUTS
    # ==================================================

    # These records are already classified by the producer.
    # Preserve their original fields and topic information.

    application_logs = application_df

    quality_topic_events = quality_topic_df

    # ==================================================
    # 17. DEFINE ALL SIX OUTPUTS
    # ==================================================

    output_dataframes = {
        "processed_events.csv": processed,
        "failed_events.csv": failed,
        "quality_issues.csv": quality,
        "slow_events.csv": slow,
        "application_logs.csv": application_logs,
        "quality_topic_events.csv": quality_topic_events,
    }

    # ==================================================
    # 18. SAVE CSV OUTPUTS
    # ==================================================

    print("\n========== SAVING SIX OUTPUT FILES ==========\n")

    for filename, dataframe in output_dataframes.items():

        output_path = OUTPUT_DIR / filename

        pandas_df = dataframe.toPandas()

        pandas_df.to_csv(
            output_path,
            index=False
        )

        print(
            f"{filename} | "
            f"Records: {len(pandas_df)} | "
            f"Size: {output_path.stat().st_size} bytes"
        )

    # ==================================================
    # 19. PROCESSING SUMMARY
    # ==================================================

    print("\n========== PROCESSING SUMMARY ==========")

    print("Pipeline events:", processed.count())
    print("Failed executions:", failed.count())
    print("Slow executions:", slow.count())
    print("Pipeline quality issues:", quality.count())
    print("Application logs:", application_logs.count())
    print("Quality topic events:", quality_topic_events.count())

    # ==================================================
    # 20. PIPELINE STATUS
    # ==================================================

    print("\n========== PIPELINE STATUS ==========")

    processed.groupBy("status").count().show()

    # ==================================================
    # 21. VALIDATE ALL OUTPUT FILES
    # ==================================================

    print("\n========== OUTPUT VALIDATION ==========")

    for filename in OUTPUT_FILES:

        output_path = OUTPUT_DIR / filename

        if not output_path.exists():
            raise RuntimeError(
                f"Output file missing: {filename}"
            )

        print(
            filename,
            "->",
            output_path.stat().st_size,
            "bytes"
        )

    print("\nAll three Kafka topics processed successfully!")

finally:

    spark.stop()

    print("\nSpark session closed.")
