from pyspark.sql.functions import pandas_udf, GroupedData
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    TimestampType,
)
import pandas as pd
from typing import Iterator

# Note: In pure Spark Structured Streaming Python, arbitrary stateful processing is often done
# via applyInPandasWithState (Spark 3.1+) which is more pythonic and performant than flatMapGroupsWithState.


def process_session_logic(key, pdf: pd.DataFrame, state):
    """
    Sessionization logic using applyInPandasWithState.
    """
    # Key is a tuple, e.g., (user_id,)
    user_id = key[0]

    # Initialize or retrieve state
    if state.exists:
        session_state = state.get()
        session_id = session_state["session_id"]
        start_time = session_state["start_time"]
        event_count = session_state["event_count"]
    else:
        # New session
        session_id = f"{user_id}-{int(pdf['event_time'].min().timestamp())}"
        start_time = pdf["event_time"].min()
        event_count = 0

    # Update state
    event_count += len(pdf)

    # Typically you'd check for timeouts here if not handled by the engine's timeout configuration
    # But applyInPandasWithState handles timeouts via state.setTimeoutTimestamp

    # Update the stored state
    # We need to coerce types to native Python types for json serialization if needed,
    # but here we store a simple dict or struct mapped to the state schema.
    new_state = {
        "session_id": session_id,
        "start_time": start_time,
        "event_count": event_count,
    }
    state.update(new_state)

    # Return enriched records
    # We add session_id to the output
    pdf["session_id"] = session_id

    # We can also yield specific session metadata if we want output mode 'Update' or 'Append' on separate stream
    # For this use case, let's just enrich the events
    return pdf


# State Schema
SESSION_STATE_SCHEMA = StructType(
    [
        StructField("session_id", StringType(), True),
        StructField("start_time", TimestampType(), True),
        StructField("event_count", LongType(), True),
    ]
)

# Output Schema (Input Schema + session_id)
# We assume the input dataframe has the schema defined in config, plus we append session_id
# Ideally we import EVENT_SCHEMA and append.
from src.config import EVENT_SCHEMA

OUTPUT_SCHEMA = EVENT_SCHEMA.add("session_id", StringType())
