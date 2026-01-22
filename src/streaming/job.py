import sys
import os
import argparse
from pyspark.sql import SparkSession
from src.config import EVENT_SCHEMA, CHECKPOINT_DIR, SESSION_TIMEOUT_MS
from src.streaming.sessionizer import (
    process_session_logic,
    SESSION_STATE_SCHEMA,
    OUTPUT_SCHEMA,
)
from src.streaming.utils import clean_checkpoints
from src.features.aggregations import get_tumbling_window


def main(clean=False):
    if clean:
        clean_checkpoints("session_query")

    spark = (
        SparkSession.builder.appName("TealTimeFraudDetection")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # 1. Read Stream
    # For demonstration, we use the 'rate' source to generate data
    # In production, replace with: spark.readStream.format("kafka")...
    print("Starting input stream...")
    input_df = spark.readStream.format("rate").option("rowsPerSecond", 10).load()

    # Transform 'rate' output (timestamp, value) to match EVENT_SCHEMA partially for testing
    from pyspark.sql.functions import col, lit, expr, rand

    # Mock data generation mapping to EVENT_SCHEMA
    events_df = input_df.select(
        col("value").cast("string").alias("event_id"),
        (col("value") % 10).cast("string").alias("user_id"),  # 10 unique users
        col("timestamp").alias("event_time"),
        expr("CASE WHEN rand() > 0.5 THEN 'click' ELSE 'transaction' END").alias(
            "event_type"
        ),
        (rand() * 100).alias("amount"),
        lit("device_001").alias("device_id"),
        lit("127.0.0.1").alias("ip_address"),
    )

    # 2. Apply Sessionization (Arbitrary Stateful Processing)
    # Apply appliesInPandasWithState
    # Group by user_id
    sessionized_df = events_df.groupBy("user_id").applyInPandasWithState(
        stateful_processor=process_session_logic,
        outputStructType=OUTPUT_SCHEMA,
        stateStructType=SESSION_STATE_SCHEMA,
        outputMode="append",
        timeoutConf="EventTimeTimeout",
    )

    # 3. Apply Aggregations (e.g. Tumbling Window)
    aggregated_df = get_tumbling_window(sessionized_df, time_col="event_time")

    # 4. Write Stream (Console for debugging)
    query = (
        aggregated_df.writeStream.outputMode("update")
        .format("console")
        .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, "session_query"))
        .option("truncate", "false")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--clean", action="store_true", help="Clean checkpoints before starting"
    )
    args = parser.parse_args()

    main(clean=args.clean)
