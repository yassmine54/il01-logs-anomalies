
"""M3: score log windows using the fitted KMeans model."""

import json
import math
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, BooleanType, StringType
from pyspark.ml import PipelineModel
from pyspark.sql.functions import udf


MODEL_DIR = "/state/model"
MODEL_VERSION = "kmeans-baseline-v1"


def score_windows(df):
    """
    Score closed windows using the saved KMeans model.

    If the model is absent, anomaly fields remain typed null values.
    """

    # Remove previous scoring columns if they already exist
    result = df.drop(
        "anomaly_score",
        "is_anomaly",
        "model_version"
    )

    pipeline_path = os.path.join(MODEL_DIR, "pipeline")
    metadata_path = os.path.join(MODEL_DIR, "metadata.json")

    # 1. If the model is absent, return null scoring columns
    if not os.path.exists(pipeline_path) or not os.path.exists(metadata_path):
        print("KMeans model unavailable: scoring fields set to null.")

        return (
            result
            .withColumn("anomaly_score", F.lit(None).cast(DoubleType()))
            .withColumn("is_anomaly", F.lit(None).cast(BooleanType()))
            .withColumn("model_version", F.lit(None).cast(StringType()))
        )

    # 2. Load model metadata and threshold
    with open(metadata_path, "r", encoding="utf-8") as file:
        metadata = json.load(file)

    threshold = float(metadata["threshold"])
    version = metadata["version"]

    # 3. Load the trained pipeline
    model = PipelineModel.load(pipeline_path)

    # 4. Get the KMeans cluster centers
    centers = [
        center.tolist()
        for center in model.stages[-1].clusterCenters()
    ]

    def calculate_distance(vector, cluster_id):
        center = centers[int(cluster_id)]

        return float(math.sqrt(
            sum(
                (float(value) - float(center[i])) ** 2
                for i, value in enumerate(vector)
            )
        ))

    distance_udf = udf(calculate_distance, DoubleType())

    # 5. Determine whether each minute is closed
    result = result.withColumn(
        "_minute_ts",
        F.col("minute_start").cast("timestamp")
    )

    is_closed = (
        F.col("_minute_ts") <
        F.date_trunc("minute", F.current_timestamp())
    )

    # 6. Apply the trained pipeline
    scored = model.transform(result)

    # 7. Calculate anomaly score and classify closed windows
    scored = (
        scored
        .withColumn(
            "anomaly_score",
            F.when(
                is_closed,
                distance_udf(F.col("features"), F.col("prediction"))
            ).otherwise(F.lit(None).cast(DoubleType()))
        )
        .withColumn(
            "is_anomaly",
            F.when(
                is_closed,
                F.col("anomaly_score") > F.lit(threshold)
            ).otherwise(F.lit(None).cast(BooleanType()))
        )
        .withColumn(
            "model_version",
            F.when(
                is_closed,
                F.lit(version)
            ).otherwise(F.lit(None).cast(StringType()))
        )
    )

    # 8. Remove temporary ML columns
    return scored.drop(
        "_minute_ts",
        "raw_features",
        "features",
        "prediction"
    )


def main():
    spark = SparkSession.builder.appName("M3-KMeans-Scoring").getOrCreate()

    try:
        project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        csv_path = os.path.join(project_dir, "fixtures", "holdout_minutes.csv")

        # Read holdout separately from training data
        holdout = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .csv(csv_path)
            .withColumn("minute_start", F.to_timestamp("minute_start"))
            .withColumn("error_count", F.col("error_count").cast("double"))
            .withColumn("error_rate", F.col("error_rate").cast("double"))
        )

        # Apply the saved model
        predictions = score_windows(holdout)

        print("Holdout predictions:")
        predictions.select(
            "service",
            "minute_start",
            "error_count",
            "error_rate",
            "expected_incident",
            "anomaly_score",
            "is_anomaly",
            "model_version"
        ).orderBy("minute_start", "service").show(30, truncate=False)

        # Calculate confusion matrix
        evaluated = predictions.filter(
            F.col("is_anomaly").isNotNull()
        )

        metrics = evaluated.agg(
            F.sum(
                F.when(
                    (F.col("expected_incident") == 1) &
                    (F.col("is_anomaly") == True), 1
                ).otherwise(0)
            ).alias("TP"),
            F.sum(
                F.when(
                    (F.col("expected_incident") == 0) &
                    (F.col("is_anomaly") == True), 1
                ).otherwise(0)
            ).alias("FP"),
            F.sum(
                F.when(
                    (F.col("expected_incident") == 1) &
                    (F.col("is_anomaly") == False), 1
                ).otherwise(0)
            ).alias("FN"),
            F.sum(
                F.when(
                    (F.col("expected_incident") == 0) &
                    (F.col("is_anomaly") == False), 1
                ).otherwise(0)
            ).alias("TN")
        ).first()

        tp = metrics["TP"] or 0
        fp = metrics["FP"] or 0
        fn = metrics["FN"] or 0
        tn = metrics["TN"] or 0

        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0

        print("Confusion matrix:")
        print(f"TP={tp}, FP={fp}, FN={fn}, TN={tn}")
        print(f"Precision={precision:.4f}")
        print(f"Recall={recall:.4f}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
