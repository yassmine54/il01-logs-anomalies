
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType, TimestampType
from spark.analytics import parse_bronze

spark = SparkSession.builder.appName("M3-Test-Parse-Bronze").getOrCreate()

try:
    schema = StructType([
        StructField("raw_json", StringType(), True),
        StructField("topic", StringType(), True),
        StructField("partition", IntegerType(), True),
        StructField("offset", LongType(), True),
        StructField("kafka_ts", TimestampType(), True)
    ])

    bronze = spark.read.schema(schema).json("fixtures/bronze.jsonl")

    valid, rejected = parse_bronze(bronze)

    valid_count = valid.count()
    rejected_count = rejected.count()

    print("Événements valides :", valid_count)
    print("Événements rejetés :", rejected_count)

    assert valid_count == 8, "Le nombre d'événements valides devrait être 8."
    assert rejected_count == 2, "Le nombre d'événements rejetés devrait être 2."

    print("SUCCES : parse_bronze fonctionne correctement.")

finally:
    spark.stop()
