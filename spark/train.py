
"""M3: train a KMeans baseline model and save its anomaly threshold."""

import json
import math
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.sql.functions import udf


FEATURES = ["error_count", "error_rate"]
K = 2
SEED = 42
MODEL_VERSION = "kmeans-baseline-v1"
MODEL_DIR = "/state/model"


def main():
    spark = SparkSession.builder.appName("M3-KMeans-Training").getOrCreate()

    try:
        # 1. Locate and read the baseline CSV
        project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        csv_path = os.path.join(project_dir, "fixtures", "baseline_minutes.csv")

        schema = StructType([
            StructField("service", StringType(), True),
            StructField("minute_start", StringType(), True),
            StructField("total_count", LongType(), True),
            StructField("error_count", LongType(), True),
            StructField("error_rate", DoubleType(), True),
        ])

        baseline = (
            spark.read
            .option("header", "true")
            .schema(schema)
            .csv(csv_path)
            .select(
                F.col("error_count").cast("double"),
                F.col("error_rate").cast("double")
            )
        )

        if baseline.count() == 0:
            raise ValueError("The baseline dataset is empty.")

        # 2. Build the ML pipeline
        assembler = VectorAssembler(
            inputCols=FEATURES,
            outputCol="raw_features"
        )

        scaler = StandardScaler(
            inputCol="raw_features",
            outputCol="features",
            withMean=True,
            withStd=True
        )

        kmeans = KMeans(
            k=K,
            seed=SEED,
            featuresCol="features"
        )

        pipeline = Pipeline(stages=[assembler, scaler, kmeans])

        # 3. Train only on baseline data
        model = pipeline.fit(baseline)

        # 4. Calculate distance from each point to its assigned cluster center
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

        scored_baseline = (
            model.transform(baseline)
            .withColumn(
                "anomaly_score",
                distance_udf(F.col("features"), F.col("prediction"))
            )
        )

        # 5. Calculate the 99th percentile threshold
        threshold = scored_baseline.approxQuantile(
            "anomaly_score", [0.99], 0.0
        )[0]

        # 6. Save the trained model
        os.makedirs(MODEL_DIR, exist_ok=True)

        model_path = os.path.join(MODEL_DIR, "pipeline")
        model.write().overwrite().save(model_path)

        # 7. Save model metadata atomically
        metadata = {
            "threshold": float(threshold),
            "features": FEATURES,
            "k": K,
            "seed": SEED,
            "version": MODEL_VERSION,
            "baseline_rows": baseline.count()
        }

        metadata_path = os.path.join(MODEL_DIR, "metadata.json")
        temporary_path = metadata_path + ".tmp"

        with open(temporary_path, "w", encoding="utf-8") as file:
            json.dump(metadata, file, indent=4)

        os.replace(temporary_path, metadata_path)

        print("KMeans training completed successfully.")
        print(json.dumps(metadata, indent=4))

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
