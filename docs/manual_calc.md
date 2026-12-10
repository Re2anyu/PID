# Hitung manual golden dataset (7 baris, 2 halaman)

Perangkat: D1, D2 -> R1 (Lab Komputasi); D3 -> R2 (Ruang Server); D4 nonaktif; D9 tidak terdaftar.
Waktu acuan "sekarang": 2026-12-01 03:00 UTC (10:00 WIB). Semua `recorded_at` lebih awal, jadi lolos aturan masa depan.

| # | Hlm | event_id | device | suhu | Pemeriksaan (urutan: field, waktu, suhu, perangkat, dedup) | Hasil |
|---|---|---|---|---|---|---|
| 1 | 1 | e1 | D1 | 26.0 | lolos semua; pertama kali | CLEAN (R1) |
| 2 | 1 | e2 | D2 | 28.0 | lolos semua | CLEAN (R1) |
| 3 | 1 | e3 | D3 | 22.5 | lolos semua; pertama kali | CLEAN (R2) |
| 4 | 1 | e1 | D1 | 26.0 | lolos validasi; event_id sudah ada, isi identik | QUARANTINE: DUPLICATE |
| 5 | 2 | e4 | D3 | 99.0 | 99 > 60 | QUARANTINE: INVALID_TEMP |
| 6 | 2 | e5 | D9 | 24.0 | D9 tidak ada di tabel device | QUARANTINE: UNKNOWN_DEVICE |
| 7 | 2 | e3 | D3 | 35.0 | event_id sudah ada, isi BERBEDA (22.5 vs 35.0) | QUARANTINE: ID_CONFLICT (yang pertama menang) |

Hitungan: 7 baris = 3 clean + 4 karantina (1 DUPLICATE, 1 INVALID_TEMP, 1 UNKNOWN_DEVICE, 1 ID_CONFLICT). Tidak ada baris yang hilang.

**R1:** n = 2 (e1, e2); rata-rata = (26.0 + 28.0) / 2 = 54.0 / 2 = **27.00**; min 26.00; max 28.00
**R2:** n = 1 (e3); rata-rata = **22.50**; min = max = 22.50

**Pembanding (tanpa pembersihan, rata-rata semua 7 baris):** (26 + 28 + 22.5 + 26 + 99 + 24 + 35) / 7 = 260.5 / 7 = **37.21 C**
-> menyesatkan: lebih dari 10 C di atas nilai sebenarnya dan tidak memisahkan ruang.

Rata-rata naif per ruang (hanya join, tanpa validasi/dedup): R1 = (26+28+26)/3 = 26.67 ; R2 = (22.5+99+35)/3 = 52.17 -> menunjukkan dampak tiap aturan.

Kasus tepi yang tidak muat di 7 baris (MISSING_FIELD, BAD_TIMESTAMP, INACTIVE_DEVICE, batas 0/60, batas +5 menit) diuji di `tests/test_core.py::EdgeCases`.
