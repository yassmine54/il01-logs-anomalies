"""Generate a daily incident report from Hudi Gold."""

import json
import sys
import argparse
from pathlib import Path
from datetime import datetime, timezone, timedelta, date

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from lake.hudi_io import read_gold
from shared.contract import REPORT_DIR


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--date",
        default=str(
            datetime.now(timezone.utc).date()
            - timedelta(days=1)
        )
    )
    args = parser.parse_args()
    report_date = date.fromisoformat(args.date).isoformat()

    spark = (
        SparkSession.builder
        .appName("IL01-Incident-Report")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        gold = read_gold(spark).filter(
            F.col("event_date") == report_date
        )

        invalid = gold.filter(
            F.col("total_count").isNull() |
            F.col("error_count").isNull() |
            (F.col("total_count") <= 0) |
            (F.col("error_count") < 0) |
            (F.col("error_count") > F.col("total_count"))
        ).count()

        if invalid:
            raise ValueError("Invalid Gold records detected")

        rows = gold.groupBy("service").agg(
            F.sum("total_count").alias("logs"),
            F.sum("error_count").alias("errors"),
            F.sum(
                F.when(F.col("is_anomaly") == True, 1)
                .otherwise(0)
            ).alias("anomalies"),
            F.sum(
                F.when(F.col("is_anomaly").isNull(), 1)
                .otherwise(0)
            ).alias("unscored_windows")
        ).orderBy("service").collect()

        services = [row.asDict() for row in rows]

        total_logs = sum(r["logs"] for r in services)
        total_errors = sum(r["errors"] for r in services)

        report = {
            "date": report_date,
            "generated_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "total_logs": total_logs,
            "total_errors": total_errors,
            "error_rate_percent": round(
                100 * total_errors / total_logs, 2
            ) if total_logs else None,
            "total_anomalies": sum(
                r["anomalies"] for r in services
            ),
            "unscored_windows": sum(
                r["unscored_windows"] for r in services
            ),
            "data_quality": "PASS" if services else "NO_DATA",
            "services": services
        }

        directory = Path(REPORT_DIR)
        directory.mkdir(parents=True, exist_ok=True)

        output = directory / f"incidents_{report_date}.json"
        temporary = output.with_suffix(".tmp")

        temporary.write_text(
            json.dumps(report, indent=4),
            encoding="utf-8"
        )
        temporary.replace(output)

        print(json.dumps(report, indent=4))
        print(f"[REPORT] Saved to {output}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
