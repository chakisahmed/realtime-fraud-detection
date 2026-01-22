# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 1: Streaming Session Architecture Setup

# COMMAND ----------

# MAGIC %pip install -r ../requirements.txt

# COMMAND ----------

import sys
import os

# Ensure the root project directory is in sys.path to allow importing from src
# In Databricks Repos, the working directory is the repo root, but sometimes (e.g. in notebooks) it might be different.
# This ensures we can import src.
project_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
if project_root not in sys.path:
    sys.path.append(project_root)

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, expr, rand
from src.config import EVENT_SCHEMA, CHECKPOINT_DIR
from src.streaming.sessionizer import (
    process_session_logic,
    SESSION_STATE_SCHEMA,
    OUTPUT_SCHEMA,
)
from src.features.aggregations import get_tumbling_window

# COMMAND ----------

# Setup
spark.conf.set("spark.sql.shuffle.partitions", "4")
CHECKPOINT_LOCATION = "/tmp/tealtime/checkpoints/session_query"

# Clean checkpoint for fresh run
# dbutils.fs.rm(CHECKPOINT_LOCATION, True)

# COMMAND ----------

# 1. Read Stream (Rate Source for Mock)
input_df = spark.readStream.format("rate").option("rowsPerSecond", 10).load()

events_df = input_df.select(
    col("value").cast("string").alias("event_id"),
    (col("value") % 10).cast("string").alias("user_id"),
    col("timestamp").alias("event_time"),
    expr("CASE WHEN rand() > 0.5 THEN 'click' ELSE 'transaction' END").alias(
        "event_type"
    ),
    (rand() * 100).alias("amount"),
    lit("device_001").alias("device_id"),
    lit("127.0.0.1").alias("ip_address"),
)

# COMMAND ----------

# 2. Sessionization
sessionized_df = (
    events_df.withWatermark("event_time", "10 minutes")
    .groupBy("user_id")
    .applyInPandasWithState(
        stateful_processor=process_session_logic,
        outputStructType=OUTPUT_SCHEMA,
        stateStructType=SESSION_STATE_SCHEMA,
        outputMode="append",
        timeoutConf="EventTimeTimeout",
    )
)

# COMMAND ----------

# 3. Aggregations
aggregated_df = get_tumbling_window(sessionized_df, time_col="event_time")

# COMMAND ----------

# 4. Display
display(aggregated_df)
