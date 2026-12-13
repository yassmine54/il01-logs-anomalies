from pyspark.sql import SparkSession, functions as F
import spark.score as score

spark = SparkSession.builder.appName("M3-Test-Missing-Model").getOrCreate()

original_model_dir = score.MODEL_DIR

try:
    # Utiliser un dossier de test qui n'existe pas
    score.MODEL_DIR = "/state/model-test-absent"

    df = spark.range(1).select(
        (F.current_timestamp() - F.expr("INTERVAL 1 MINUTE")).alias("minute_start"),
        F.lit("payment").alias("service"),
        F.lit(2).cast("double").alias("error_count"),
        F.lit(0.5).cast("double").alias("error_rate"),
        F.lit(None).cast("double").alias("anomaly_score"),
        F.lit(None).cast("boolean").alias("is_anomaly"),
        F.lit(None).cast("string").alias("model_version")
    )

    result = score.score_windows(df)

    result.select(
        "service",
        "anomaly_score",
        "is_anomaly",
        "model_version"
    ).show(truncate=False)

finally:
    score.MODEL_DIR = original_model_dir
    spark.stop()