-- Skema PostgreSQL. Dijalankan otomatis oleh container postgres (docker-entrypoint-initdb.d).
-- Sumber B: metadata
CREATE TABLE room (
  room_id   VARCHAR(10) PRIMARY KEY,
  room_name VARCHAR(100) NOT NULL,
  building  VARCHAR(50),
  floor     INT
);
CREATE TABLE device (
  device_id VARCHAR(20) PRIMARY KEY,
  room_id   VARCHAR(10) NOT NULL REFERENCES room(room_id),
  status    VARCHAR(10) NOT NULL DEFAULT 'active' CHECK (status IN ('active','inactive'))
);

-- Kontrol pipeline
CREATE TABLE pipeline_run (
  run_id          SERIAL PRIMARY KEY,
  source          VARCHAR(30) NOT NULL,
  started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at     TIMESTAMPTZ,
  status          VARCHAR(10) NOT NULL CHECK (status IN ('RUNNING','COMPLETE','PARTIAL','FAILED')),
  pages_ok        TEXT,
  pages_failed    TEXT,
  note            TEXT,
  rows_staged     INT NOT NULL DEFAULT 0,
  rows_clean      INT NOT NULL DEFAULT 0,
  rows_quarantine INT NOT NULL DEFAULT 0
);
CREATE TABLE ingest_checkpoint (
  source       VARCHAR(30) PRIMARY KEY,
  last_page_ok INT NOT NULL DEFAULT 0,
  status       VARCHAR(12) NOT NULL DEFAULT 'IN_PROGRESS' CHECK (status IN ('IN_PROGRESS','COMPLETE')),
  run_id       INT,
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE raw_response (
  id SERIAL PRIMARY KEY, run_id INT, page INT, body TEXT, saved_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Data: raw (staging) -> processed (clean / quarantine) -> report
CREATE TABLE stg_reading (
  stg_id      BIGSERIAL PRIMARY KEY,
  run_id      INT,
  source_page INT,
  payload     JSONB NOT NULL,
  ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  processed   BOOLEAN NOT NULL DEFAULT false
);
CREATE INDEX ix_stg_unprocessed ON stg_reading(stg_id) WHERE NOT processed;
CREATE TABLE clean_reading (
  event_id      VARCHAR(36) PRIMARY KEY,
  device_id     VARCHAR(20) NOT NULL REFERENCES device(device_id),
  room_id       VARCHAR(10) NOT NULL REFERENCES room(room_id),
  recorded_at   TIMESTAMPTZ NOT NULL,
  temperature_c NUMERIC(5,2) NOT NULL CHECK (temperature_c BETWEEN 0 AND 60),
  run_id        INT
);
CREATE INDEX ix_clean_room ON clean_reading(room_id, recorded_at);
CREATE TABLE quarantine_reading (
  q_id          BIGSERIAL PRIMARY KEY,
  stg_id        BIGINT,
  run_id        INT,
  payload       JSONB,
  reject_reason VARCHAR(20) NOT NULL CHECK (reject_reason IN
    ('INVALID_TEMP','UNKNOWN_DEVICE','INACTIVE_DEVICE','BAD_TIMESTAMP','MISSING_FIELD','ID_CONFLICT','DUPLICATE')),
  detail        TEXT,
  quarantined_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE report_avg_temp (
  run_id       INT NOT NULL,
  room_id      VARCHAR(10) NOT NULL REFERENCES room(room_id),
  n_events     INT NOT NULL,
  avg_temp_c   NUMERIC(5,2) NOT NULL,
  min_temp_c   NUMERIC(5,2) NOT NULL,
  max_temp_c   NUMERIC(5,2) NOT NULL,
  generated_at TIMESTAMPTZ NOT NULL,
  status       VARCHAR(10) NOT NULL CHECK (status IN ('COMPLETE','PARTIAL')),
  PRIMARY KEY (run_id, room_id)
);

-- Jalur streaming (Spark Structured Streaming)
CREATE TABLE stream_window_avg (
  window_start TIMESTAMPTZ NOT NULL,
  window_end   TIMESTAMPTZ NOT NULL,
  room_id      VARCHAR(10) NOT NULL,
  n_events     BIGINT NOT NULL,
  avg_temp_c   NUMERIC(6,2) NOT NULL,
  PRIMARY KEY (window_start, room_id)
);
CREATE TABLE stream_quarantine (
  id BIGSERIAL PRIMARY KEY, payload TEXT, reject_reason VARCHAR(20) NOT NULL, quarantined_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Hasil perbandingan batch Spark (uji performa)
CREATE TABLE report_avg_temp_spark (
  room_id VARCHAR(10) PRIMARY KEY, n_events BIGINT, avg_temp_c NUMERIC(6,2), min_temp_c NUMERIC(5,2), max_temp_c NUMERIC(5,2), generated_at TIMESTAMPTZ
);
