from pyspark.sql import functions as F


def get_tumbling_window(
    df, time_col="event_time", window_duration="1 minute", watermark_delay="10 minutes"
):
    """
    Applies tumbling window aggregation.
    """
    return (
        df.withWatermark(time_col, watermark_delay)
        .groupBy(F.window(time_col, window_duration), "user_id")
        .agg(
            F.count("*").alias("event_count"),
            F.sum("amount").alias("total_amount"),
            F.collect_set("event_type").alias("unique_event_types"),
        )
    )


def get_sliding_window(
    df,
    time_col="event_time",
    window_duration="1 hour",
    slide_duration="5 minutes",
    watermark_delay="10 minutes",
):
    """
    Applies sliding window aggregation.
    """
    return (
        df.withWatermark(time_col, watermark_delay)
        .groupBy(F.window(time_col, window_duration, slide_duration), "user_id")
        .agg(F.count("*").alias("velocity_count"), F.avg("amount").alias("avg_amount"))
    )
