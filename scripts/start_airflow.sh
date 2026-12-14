#!/bin/bash
set -euo pipefail

cd /workspace

echo "[INIT] Initializing Airflow database"
airflow db migrate

echo "[INIT] Configuring Spark execution pool"
airflow pools set il01_spark 1 "Serialize Spark and Hudi jobs"

if [ "${RUN_PIPELINE:-0}" = "1" ]; then
    if [ ! -f /state/model/metadata.json ] || \
       [ ! -d /state/model/pipeline ]; then

        echo "[INIT] Training KMeans model"
        bash scripts/spark_submit.sh spark/train.py

    else
        echo "[INIT] Existing KMeans model found"
    fi
fi

echo "[INIT] Starting Airflow"
exec airflow standalone
