# Laporan pengujian

## A. Sudah dijalankan (lingkungan: Python 3.12, 1 vCPU, tanpa Docker)
`python -m unittest discover -s tests -t .` -> **36 uji, semua lulus** (3 backoff, 14 logika inti, 19 alur batch dengan transport palsu).
`python -m tests.perf_core` -> lihat `perf_result.txt`.

| Aspek (BRONE §5) | Uji | Hasil |
|---|---|---|
| Functional | core: validasi, dedup, agregasi, pembulatan | lulus |
| Integration | `test_pipeline`: ingest -> transform -> publish di store in-memory | lulus |
| Data quality | golden dataset = hitung manual (R1 27.00; R2 22.50); 3 clean + 4 karantina = 7 | lulus |
| Failure handling | timeout 3x retry -> PARTIAL -> resume; 5xx; 401 refresh; 403; 429 Retry-After; JSON rusak; halaman kosong (awal/tengah/akhir); penanda konflik; DB metadata mati | lulus |
| Performance | 10 rb / 100 rb / 1 jt baris: 216 rb / 174 rb / 127 rb baris/detik | terukur |

## B. Belum dijalankan (butuh Docker pada mesin kelompok) - isi hasil aktual + bukti
| ID | Aspek | Skenario | Hasil harapan | Hasil aktual | Bukti |
|---|---|---|---|---|---|
| I-1 | Integration | `docker compose up`, picu DAG | run COMPLETE; 3 clean, 4 karantina pada data golden | [ISI] | screenshot Airflow + `/report` |
| I-2 | Integration | stream: producer -> Kafka -> Spark | baris di `stream_window_avg` setelah >= 1 menit + watermark | [ISI] | screenshot Grafana |
| F-1 | Failure | `fault timeout page=2 count=4` | PARTIAL, checkpoint 1; run berikut resume dari 2 | [ISI] | log JSON |
| F-2 | Failure | `docker compose stop postgres` saat transform | PARTIAL METADATA_UNAVAILABLE; data tetap di staging | [ISI] | log + tabel |
| S-1 | Security | `GET /report` tanpa/ salah API key | 401 | [ISI] | curl |
| S-2 | Security | login DB sebagai `report_reader`, `SELECT payload FROM quarantine_reading` | permission denied | [ISI] | psql |
| S-3 | Security | `git grep` password/secret pada repo | tidak ada kredensial | [ISI] | output grep |
| P-1 | Performance | Spark batch pada >= 1 jt baris `clean_reading` | waktu eksekusi + kesesuaian dengan SQL | [ISI] | Spark UI |
