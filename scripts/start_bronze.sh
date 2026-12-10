#!/bin/bash
set -eu
if [ "${RUN_PIPELINE:-0}" = 1 ]; then exec bash /workspace/scripts/spark_submit.sh /workspace/spark/bronze_stream.py; fi
exec sleep infinity
