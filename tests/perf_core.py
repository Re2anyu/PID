"""Uji performa logika inti (validasi + dedup + agregasi) pada data sintetis. Jalankan: python -m tests.perf_core"""
import random
import resource
import sys
import time
from datetime import datetime, timezone

from src.pipeline.core import aggregate, process_rows
from tests.helpers import DEVICES, NOW


def gen(n, seed=1):
    rnd = random.Random(seed)
    rows, devs = [], ["D1", "D2", "D3", "D9"]
    for i in range(n):
        r = {"event_id": f"e{i}", "device_id": rnd.choice(devs), "recorded_at": "2026-12-01T08:00:00+07:00",
             "temperature_c": round(rnd.uniform(20, 32), 2)}
        x = rnd.random()
        if x < 0.01: r["temperature_c"] = 99.9
        elif x < 0.02: r["recorded_at"] = "rusak"
        elif x < 0.03: r.pop("device_id")
        rows.append(r)
        if rnd.random() < 0.02:
            rows.append(dict(r))  # kirim ulang
    return rows


if __name__ == "__main__":
    print("n_input | n_clean | n_quarantine | detik | baris/detik | puncak RSS (MB)")
    for n in (10_000, 100_000, 1_000_000):
        rows = gen(n)
        t0 = time.perf_counter()
        res = process_rows(rows, DEVICES, NOW, {})
        rep = aggregate(r.clean for r in res if r.clean)
        dt = time.perf_counter() - t0
        clean = sum(1 for r in res if r.clean)
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
        print(f"{len(rows):>9} | {clean:>8} | {len(rows)-clean:>12} | {dt:6.2f} | {len(rows)/dt:>11,.0f} | {rss:6.0f}")
        assert sum(r["n_events"] for r in rep) == clean
