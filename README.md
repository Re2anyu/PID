# End-to-End Data Engineering Pipeline: Monitoring Suhu Ruang
Tugas Akhir Pemrosesan dan Infrastruktur Data, Teknik Komputer FILKOM UB. Kelanjutan Case Based 01.

## Arsitektur
REST API berhalaman (FastAPI mock) -> klien batch (retry full jitter, checkpoint) -> PostgreSQL `stg_reading` (raw)
-> validasi + dedup + join metadata -> `clean_reading` / `quarantine_reading` -> `report_avg_temp` -> FastAPI `/report` + dashboard + Grafana.
Streaming: producer -> Kafka `temperature.raw` -> Spark Structured Streaming -> `stream_window_avg` / `stream_quarantine`.
Orkestrasi: Airflow (tiap 10 menit). Monitoring: `/metrics` -> Prometheus -> Grafana. Struktur folder:
`src/pipeline` (inti), `src/mock_api`, `src/serving`, `src/streaming`, `dags/`, `sql/`, `config/`, `tests/`, `docs/`.

## Menjalankan
```bash
cp .env.example .env            # ganti SEMUA nilai; jangan commit .env
docker compose up -d --build    # jalur batch: postgres, mock-api, serving, airflow, prometheus, grafana
docker compose --profile stream up -d --build   # tambah jalur streaming (kafka, producer, spark)
```
| Layanan | URL |
|---|---|
| Dashboard / API laporan | http://localhost:8000/dashboard , `/report` (header `X-API-Key`) |
| Airflow | http://localhost:8080 (admin / AIRFLOW_ADMIN_PASSWORD) |
| Grafana | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Spark master | http://localhost:8081 |

Picu DAG `temperature_pipeline` di Airflow, atau jalankan sekali: `docker compose run --rm serving python -m src.pipeline` (butuh env ETL_DB_PASSWORD, API_CLIENT_*).

## Demo skenario kegagalan (mock API)
```bash
# halaman 2 timeout 4x -> retry 3x -> PARTIAL, lalu jalankan lagi untuk melihat resume dari halaman 2
curl -X POST localhost:8001/admin/fault -H "X-Admin-Key: $API_ADMIN_KEY" -H 'content-type: application/json' -d '{"mode":"timeout","page":2,"count":4}'
# mode lain: 500 | 429 | bad_json | empty | expire_token | forbidden
```
## Pengujian
```bash
python -m unittest discover -s tests -t .   # 36 uji, tanpa dependensi eksternal
python -m tests.perf_core                   # benchmark logika inti
```
Uji yang membutuhkan Docker (integrasi, failure, security, performa Spark) dijalankan manual; lihat `docs/test_report.md`.

## Keamanan
Kredensial hanya lewat `.env`; role DB `etl_writer` (tulis terbatas) dan `report_reader` (baca, kolom payload karantina tidak dapat dibaca); API serving memakai `X-API-Key`; mock API memakai token Bearer dengan refresh; semua port terikat ke 127.0.0.1.
