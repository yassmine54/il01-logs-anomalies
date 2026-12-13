
"""M3: parse and validate Bronze log events."""

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from spark.score import score_windows
from shared.contract import PATTERN, SILVER_DDL


def parse_bronze(df):
    """
    Parse Bronze events.

    Returns:
        valid: valid and unique events in Silver format.
        rejected: invalid, conflicting or duplicate events.
    """

    # 1. Extract the JSON content from raw_json
    json_schema = "event_id STRING, raw_line STRING"

    parsed = df.withColumn(
        "event",
        F.from_json(F.col("raw_json"), json_schema)
    )

    parsed = (
        parsed
        .withColumn("event_id", F.col("event.event_id"))
        .withColumn("raw_line", F.col("event.raw_line"))
    )

    # 2. Extract timestamp, level, service and message using regex
    names = ["ts_raw", "level", "service", "message"]

    for i, name in enumerate(names, start=1):
        parsed = parsed.withColumn(
            name,
            F.regexp_extract("raw_line", PATTERN, i)
        )

    # 3. Convert the timestamp and calculate event_date
    parsed = parsed.withColumn(
        "event_ts",
        F.try_to_timestamp(
            F.col("ts_raw"),
            F.lit("yyyy-MM-dd'T'HH:mm:ssX")
        )
    )

    parsed = (
        parsed
        .withColumn(
            "event_date",
            F.date_format("event_ts", "yyyy-MM-dd")
        )
        .withColumn(
            "ingest_ms",
            F.unix_millis("kafka_ts")
        )
    )

    # 4. Separate invalid events
    invalid_condition = (
        F.col("event_id").isNull()
        | (F.trim(F.col("event_id")) == "")
        | F.col("raw_line").isNull()
        | (F.col("ts_raw") == "")
        | F.col("event_ts").isNull()
        | (F.col("level") == "")
        | (F.col("service") == "")
        | (F.col("message") == "")
    )

    invalid = (
        parsed
        .filter(invalid_condition)
        .withColumn("reject_reason", F.lit("invalid_event"))
    )

    candidates = parsed.filter(~invalid_condition)

    # 5. Detect conflicting events with the same ID
    conflicts = (
        candidates
        .groupBy("event_id")
        .agg(F.countDistinct("raw_line").alias("content_count"))
        .filter(F.col("content_count") > 1)
        .select("event_id")
    )

    conflicting_events = (
        candidates
        .join(conflicts, on="event_id", how="inner")
        .withColumn("reject_reason", F.lit("conflicting_event_id"))
    )

    # Keep only events without conflicting IDs
    candidates = candidates.join(
        conflicts,
        on="event_id",
        how="left_anti"
    )

    # 6. Deduplicate identical event IDs
    order = Window.partitionBy("event_id").orderBy(
        F.col("ingest_ms").desc(),
        F.col("offset").desc()
    )

    ranked = candidates.withColumn(
        "row_number",
        F.row_number().over(order)
    )

    duplicates = (
        ranked
        .filter(F.col("row_number") > 1)
        .drop("row_number")
        .withColumn("reject_reason", F.lit("duplicate_event_id"))
    )

    valid = (
        ranked
        .filter(F.col("row_number") == 1)
        .select(
            "event_id",
            "event_ts",
            "level",
            "service",
            "message",
            "event_date",
            "ingest_ms"
        )
    )

    # 7. Combine all rejected events
    rejected = (
        invalid
        .unionByName(conflicting_events, allowMissingColumns=True)
        .unionByName(duplicates, allowMissingColumns=True)
    )

    return valid, rejected

def aggregate(silver):
    """
    Aggregate Silver events into one-minute Gold windows,
    grouped by service.
    """

    # 1. Group events by one-minute window and service
    grouped = silver.groupBy(
        F.window(F.col("event_ts"), "1 minute"),
        F.col("service")
    )

    # 2. Calculate total events and ERROR events
    gold = grouped.agg(
        F.count("*").cast("long").alias("total_count"),

        F.sum(
            F.when(F.col("level") == "ERROR", 1).otherwise(0)
        ).cast("long").alias("error_count"),

        F.max("ingest_ms").cast("long").alias("updated_at_ms")
    )

    # 3. Extract the beginning of the minute
    gold = gold.withColumn(
        "minute_start",
        F.col("window.start")
    )

    # 4. Calculate the error rate
    gold = gold.withColumn(
        "error_rate",
        (F.col("error_count") / F.col("total_count")).cast("double")
    )

    # 5. Build the unique window identifier
    gold = gold.withColumn(
        "window_id",
        F.concat(
            F.col("service"),
            F.lit("|"),
            F.date_format(
                "minute_start",
                "yyyy-MM-dd'T'HH:mm:ss'Z'"
            )
        )
    )

       # 6. Add event_date
    gold = gold.withColumn(
        "event_date",
        F.date_format("minute_start", "yyyy-MM-dd")
    )

    # 7. Apply the trained KMeans model
    gold = score_windows(gold)
    # 7. Select columns in the exact Gold contract order
    return gold.select(
        "window_id",
        "minute_start",
        "service",
        "total_count",
        "error_count",
        "error_rate",
        "anomaly_score",
        "is_anomaly",
        "model_version",
        "event_date",
        "updated_at_ms"
    )
