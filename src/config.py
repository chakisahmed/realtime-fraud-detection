import os
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType, LongType

# Paths
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CHECKPOINT_DIR = os.path.join(BASE_DIR, "checkpoints")
DATA_DIR = os.path.join(BASE_DIR, "data")
OUTPUT_DIR = os.path.join(BASE_DIR, "output")

# Ensure directories exist
os.makedirs(CHECKPOINT_DIR, exist_ok=True)
os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Event Schema
# Common fields for fraud detection: user_id, event_time, event_type, amount, device_id, ip_address
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("user_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("event_type", StringType(), True), # click, transaction, login
    StructField("amount", DoubleType(), True),
    StructField("device_id", StringType(), True),
    StructField("ip_address", StringType(), True)
])

# Streaming Configs
SHUFFLE_PARTITIONS = 4  # Low for local development
WATERMARK_DELAY = "10 minutes"
SESSION_TIMEOUT_MS = 30 * 60 * 1000 # 30 minutes
