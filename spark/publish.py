"""Publish a Hudi Gold snapshot to PostgreSQL atomically."""

import os
import sys
from pathlib import Path
from itertools import islice
from contextlib import closing

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import psycopg2
from psycopg2.extras import execute_values

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lake.hudi_io import read_gold


COLUMNS = [
    "window_id",
    "minute_start",
    "service",
    "total_count",
    "error_count",
    "error_rate",
    "anomaly_score",
    "is_anomaly",
    "model_version",
    "updated_at_ms"
]


def publish(spark):
    gold = read_gold(spark).select(*COLUMNS)

    gold = gold.withColumn(
        "minute_start",
        F.date_format(
            "minute_start",
            "yyyy-MM-dd'T'HH:mm:ssXXX"
        )
    )

    connection = psycopg2.connect(
        host=os.environ["PG_HOST"],
        dbname=os.environ["PG_DATABASE"],
        user=os.environ["PG_USER"],
        password=os.environ["PG_PASSWORD"]
    )

    sql = """
        INSERT INTO gold_errors_minute (
            window_id, minute_start, service,
            total_count, error_count, error_rate,
            anomaly_score, is_anomaly,
            model_version, updated_at_ms
        ) VALUES %s
    """

    total = 0

    with closing(connection) as conn:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SET LOCAL TIME ZONE 'UTC'")

                cur.execute(
                    "LOCK TABLE gold_errors_minute "
                    "IN SHARE ROW EXCLUSIVE MODE"
                )

                cur.execute(
                    "DELETE FROM gold_errors_minute"
                )

                iterator = gold.toLocalIterator()

                while True:
                    rows = list(islice(iterator, 500))

                    if not rows:
                        break

                    values = []

                    for row in rows:
                        if not (
                            0 <= row.error_count
                            <= row.total_count
                        ):
                            raise ValueError(
                                "Invalid Gold counts"
                            )

                        values.append(
                            tuple(row[c] for c in COLUMNS)
                        )

                    execute_values(cur, sql, values)
                    total += len(values)

                if total == 0:
                    raise RuntimeError(
                        "Empty Gold snapshot; rollback."
                    )

    print(f"[POSTGRES] Published {total} Gold rows")


def main():
    spark = (
        SparkSession.builder
        .appName("IL01-Gold-Publication")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        publish(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
