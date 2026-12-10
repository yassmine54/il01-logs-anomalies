#!/bin/bash
set -euo pipefail
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres <<'SQL'
CREATE DATABASE airflow;
SQL
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d observability -v reader_password="$GRAFANA_READER_PASSWORD" <<'SQL'
CREATE ROLE grafana_reader LOGIN PASSWORD :'reader_password';
CREATE TABLE gold_errors_minute (
 window_id text PRIMARY KEY, minute_start timestamptz NOT NULL,
 service text NOT NULL, total_count bigint NOT NULL, error_count bigint NOT NULL,
 error_rate double precision NOT NULL, anomaly_score double precision,
 is_anomaly boolean, model_version text, updated_at_ms bigint NOT NULL
);
CREATE INDEX gold_minute_idx ON gold_errors_minute(minute_start,service);
CREATE TABLE mock_gold_errors_minute (LIKE gold_errors_minute INCLUDING ALL);
GRANT CONNECT ON DATABASE observability TO grafana_reader;
GRANT USAGE ON SCHEMA public TO grafana_reader;
GRANT SELECT ON gold_errors_minute, mock_gold_errors_minute TO grafana_reader;
SQL
