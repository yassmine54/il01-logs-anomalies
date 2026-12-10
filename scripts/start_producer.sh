#!/bin/bash
set -eu
if [ "${RUN_PIPELINE:-0}" = 1 ]; then exec python /workspace/ingestion/producer.py; fi
exec sleep infinity
