
from pyspark.sql import SparkSession
from pyspark.sql.types import *

from spark.analytics import aggregate

spark = SparkSession.builder.appName("M3-Test-Aggregate").getOrCreate()

try:
    schema = StructType([
        StructField("event_id", StringType()),
        StructField("event_ts", TimestampType()),
        StructField("level", StringType()),
        StructField("service", StringType()),
        StructField("message", StringType()),
        StructField("event_date", StringType()),
        StructField("ingest_ms", LongType())
    ])

    silver = spark.read.schema(schema).json(
        "fixtures/silver_expected.jsonl"
    )

    gold = aggregate(silver)

    gold.show(truncate=False)

    assert gold.count() == 5, "On attend 5 fenêtres Gold."

    assert gold.filter(
        gold.total_count == 0
    ).count() == 0

    assert gold.filter(
        gold.anomaly_score.isNull()
    ).count() == 0

    assert gold.filter(
        gold.model_version != "kmeans-baseline-v1"
    ).count() == 0

    print("SUCCES : agrégation Gold et scoring ML validés.")

finally:
    spark.stop()
