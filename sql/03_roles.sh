#!/bin/bash
# Hak akses minimum (least privilege). Kata sandi dari environment, tidak ditulis di repo.
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<SQL
CREATE ROLE etl_writer LOGIN PASSWORD '${ETL_DB_PASSWORD}';
CREATE ROLE report_reader LOGIN PASSWORD '${READER_DB_PASSWORD}';
GRANT SELECT ON room, device TO etl_writer;
GRANT SELECT, INSERT, UPDATE ON pipeline_run, ingest_checkpoint, stg_reading, clean_reading,
      quarantine_reading, report_avg_temp, raw_response, stream_window_avg, stream_quarantine, report_avg_temp_spark TO etl_writer;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO etl_writer;
GRANT SELECT, DELETE ON report_avg_temp_spark TO etl_writer;
GRANT SELECT ON room, device, report_avg_temp, clean_reading, pipeline_run, ingest_checkpoint,
      stream_window_avg, report_avg_temp_spark TO report_reader;
GRANT SELECT (reject_reason, quarantined_at, run_id) ON quarantine_reading TO report_reader;
GRANT SELECT (reject_reason, quarantined_at) ON stream_quarantine TO report_reader;
SQL
