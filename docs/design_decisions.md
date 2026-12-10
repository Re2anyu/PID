# Keputusan desain dan perbaikan atas Laporan Case Based 01

Setiap baris memetakan temuan ketidakkonsistenan (nomor mengikuti analisis awal) ke keputusan yang berlaku di sistem ini.

| No | Temuan pada laporan lama | Keputusan di Tugas Akhir |
|---|---|---|
| 1-3 | Daftar isi, penomoran bab, dan "1.2" ganda berantakan | Laporan Tugas Akhir disusun ulang mengikuti 14 bagian di BRONE |
| 4 | BAB III, flowchart, SQL, hitung manual tidak ada | Dibuat: `sql/`, `docs/manual_calc.md`, diagram di laporan |
| 5, 6, 7 | Typo `tempererature_c`, `UKNOWN_DEVICE`, "prima key", "reduplikasi" | Nama baku: `temperature_c`, `UNKNOWN_DEVICE`, primary key, deduplikasi |
| 8 | Data 2 halaman vs ilustrasi 5 halaman | Golden dataset 2 halaman untuk hitung manual; skenario 5 halaman memakai data uji lain (`numbered_pages`) |
| 9 | "SUSPECT" tanpa definisi | Tidak dipakai. Dicatat sebagai pengembangan lanjutan |
| 10 | Rumus backoff tidak tampil; cap 30 s tak pernah aktif | Rumus ditulis eksplisit; cap dipertahankan sebagai pengaman bila MAX_RETRIES dinaikkan (diuji) |
| 12 | Penanda akhir ganda tanpa aturan konflik | `decide_end`: satu penanda -> dipakai; dua penanda bertentangan -> PARTIAL `END_MARKER_CONFLICT` |
| 13 | Halaman pertama kosong tanpa status | FAILED `EMPTY_FIRST_PAGE`: tidak ada laporan baru, laporan lama utuh, alert dikirim |
| 14 | DB metadata mati vs syarat COMPLETE | Data tetap di staging; status PARTIAL `METADATA_UNAVAILABLE`; tanpa laporan; transform diulang pada run berikutnya |
| 15 | Status/run tidak punya tempat | Tabel `pipeline_run`; `report_avg_temp` mendapat `run_id` dan `status` |
| 16 | Duplikat identik hilang tanpa jejak | Alasan baru `DUPLICATE` di karantina (baris tetap bisa diaudit) |
| 17 | `device.status` tak terpakai | Perangkat bukan `active` -> `INACTIVE_DEVICE` |
| 18 | Tipe timestamp tidak konsisten | Semua `TIMESTAMPTZ`; timestamp tanpa zona waktu ditolak (`BAD_TIMESTAMP`) |
| baru | Checkpoint `last_page_ok = 5` setelah selesai akan membuat run berikutnya mulai dari halaman 6 | Kolom `ingest_checkpoint.status`; resume hanya bila `IN_PROGRESS`, run setelah `COMPLETE` mulai dari halaman 1 |
| baru | `next_page` bisa bukan angka berurutan | Penanda hanya dipakai untuk menentukan lanjut/berhenti; halaman berikutnya selalu `page + 1` |
| baru | 429 tanpa batas percobaan | Retry 429 ikut dibatasi `MAX_RETRIES = 3` agar tidak berputar selamanya |
| baru | Suhu non-numerik: MISSING atau INVALID? | Kosong/null -> MISSING_FIELD; ada tetapi bukan angka/NaN/bool -> INVALID_TEMP |
| baru | Urutan pemeriksaan tidak ditentukan | MISSING_FIELD -> BAD_TIMESTAMP -> INVALID_TEMP -> UNKNOWN/INACTIVE_DEVICE -> dedup |

## Batasan yang diketahui
- Laporan menghitung rata-rata atas **seluruh** `clean_reading` (kumulatif), bukan jendela waktu tertentu.
- Jalur stream memakai `dropDuplicatesWithinWatermark`: DUPLICATE dan ID_CONFLICT tidak dibedakan/dicatat di stream (dicatat di batch).
- Jalur batch memuat data ke memori (870 MB pada 1 juta baris, lihat `perf_result.txt`); untuk volume lebih besar dipakai `spark_batch.py`.
- Spark berjalan dengan 1 worker di satu mesin: terdistribusi secara arsitektur, bukan secara fisik.
- `NIM` anggota pertama berpola berbeda pada laporan lama (…0300… vs …0301…): mohon diverifikasi manual.
- Karantina bersifat per pemrosesan, bukan per kejadian unik: baris tidak valid yang ditarik ulang pada run berikutnya dikarantina lagi, sehingga hitungan karantina bertambah (laporan tidak terpengaruh). Ditemukan saat uji Docker.
