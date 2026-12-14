"""Integrate Bronze, Silver, Gold and KMeans processing."""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from shared.contract import (
    BRONZE, BRONZE_DDL, SILVER,
    ANALYTICS_CHECKPOINT
)
from spark.analytics import parse_bronze, aggregate
from lake.hudi_io import (
    write_silver, read_silver, write_gold
)


def table_exists(spark, path):
    jvm = spark._jvm
    metadata = jvm.org.apache.hadoop.fs.Path(
        path + "/.hoodie"
    )
    fs = metadata.getFileSystem(
        spark._jsc.hadoopConfiguration()
    )
    return fs.exists(metadata)


def refresh_gold(spark):
    silver = read_silver(spark)

    gold = aggregate(silver).withColumn(
        "updated_at_ms",
        F.lit(int(time.time() * 1000)).cast("long")
    ).cache()

    try:
        count = gold.count()
        if count == 0:
            raise RuntimeError("Gold is empty.")

        write_gold(gold)
        print(f"[GOLD] Published {count} windows")
    finally:
        gold.unpersist()


def process_batch(batch, batch_id):
    spark = batch.sparkSession
    valid, rejected = parse_bronze(batch)

    # Event IDs are immutable. Do not insert existing IDs again.
    if table_exists(spark, SILVER):
        existing = read_silver(spark).select("event_id")
        valid = valid.join(existing, "event_id", "left_anti")

    valid = valid.cache()

    try:
        count = valid.count()

        print(
            f"[BATCH {batch_id}] "
            f"new={count}, rejected={rejected.count()}"
        )

        if count > 0:
            write_silver(valid)
            print(f"[SILVER] Written {count} events")
    finally:
        valid.unpersist()

    if table_exists(spark, SILVER):
        refresh_gold(spark)


def main():
    spark = (
        SparkSession.builder
        .appName("IL01-Analytics")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        bronze = spark.read.parquet(BRONZE)

        if bronze.isEmpty():
            raise RuntimeError("No live Bronze records.")

        print("[BRONZE] Live data verified")

        stream = (
            spark.readStream
            .schema(BRONZE_DDL)
            .parquet(BRONZE)
        )

        query = (
            stream.writeStream
            .foreachBatch(process_batch)
            .option(
                "checkpointLocation",
                ANALYTICS_CHECKPOINT
            )
            .trigger(availableNow=True)
            .start()
        )

        query.awaitTermination()

        # Refresh scoring for windows that have since closed.
        if not table_exists(spark, SILVER):
            raise RuntimeError("Silver was not created.")

        refresh_gold(spark)
        print("Analytics completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
