
from pyspark.sql import SparkSession, functions as F
from spark.score import score_windows

spark = SparkSession.builder.appName("M3-Test-Open-Closed").getOrCreate()

try:
    # Créer une fenêtre correspondant à la minute actuelle
    base = spark.range(1).select(
        F.date_trunc("minute", F.current_timestamp()).alias("minute_start")
    )

    df = base.select(
        "minute_start",
        F.lit("test").alias("service"),
        F.lit(2).cast("long").alias("total_count"),
        F.lit(1).cast("long").alias("error_count"),
        F.lit(0.5).cast("double").alias("error_rate"),
        F.lit("test").alias("window_id"),
        F.date_format("minute_start", "yyyy-MM-dd").alias("event_date"),
        F.lit(0).cast("long").alias("updated_at_ms"),
        F.lit(None).cast("double").alias("anomaly_score"),
        F.lit(None).cast("boolean").alias("is_anomaly"),
        F.lit(None).cast("string").alias("model_version")
    )

    # Fenêtre ouverte : minute actuelle
    opened = df

    # Fenêtre fermée : minute précédente
    closed = df.withColumn(
        "minute_start",
        F.col("minute_start") - F.expr("INTERVAL 1 MINUTE")
    ).withColumn("window_id", F.lit("test-closed"))

    # Appliquer le scoring
    result = score_windows(opened.unionByName(closed))

    result.select(
        "window_id",
        "minute_start",
        "anomaly_score",
        "is_anomaly",
        "model_version"
    ).orderBy("minute_start").show(truncate=False)

finally:
    spark.stop()
