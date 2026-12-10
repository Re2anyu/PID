"""Logika inti validasi, deduplikasi, dan agregasi (murni Python, tanpa I/O).

Dipakai oleh jalur batch. Aturan mengikuti Laporan Case Based 01 (BAB II 2.1 dan 2.4),
dengan keputusan desain yang dicatat di docs/design_decisions.md.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Iterable, Optional

TEMP_MIN = Decimal("0")
TEMP_MAX = Decimal("60")
MAX_FUTURE = timedelta(minutes=5)
REQUIRED_FIELDS = ("event_id", "device_id", "recorded_at", "temperature_c")

REASONS = (
    "INVALID_TEMP", "UNKNOWN_DEVICE", "INACTIVE_DEVICE", "BAD_TIMESTAMP",
    "MISSING_FIELD", "ID_CONFLICT", "DUPLICATE",
)


@dataclass(frozen=True)
class CleanRow:
    event_id: str
    device_id: str
    room_id: str
    recorded_at: datetime
    temperature_c: Decimal


@dataclass
class RowResult:
    row: object
    clean: Optional[CleanRow]
    reason: Optional[str] = None
    detail: str = ""


def fingerprint(device_id: str, recorded_at: datetime, temp: Decimal) -> tuple:
    """Identitas isi sebuah kejadian, dipakai untuk membedakan DUPLICATE vs ID_CONFLICT."""
    utc = recorded_at.astimezone(timezone.utc).isoformat()
    return (device_id, utc, str(Decimal(temp).quantize(Decimal("0.01"))))


def parse_timestamp(value) -> datetime:
    if not isinstance(value, str):
        raise ValueError("timestamp bukan string")
    dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("timestamp tanpa zona waktu")
    return dt


def parse_temperature(value) -> Decimal:
    if isinstance(value, bool):
        raise ValueError("bool bukan suhu")
    try:
        d = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        raise ValueError("bukan angka")
    if not d.is_finite():
        raise ValueError("NaN/Infinity")
    return d


def _missing(row: dict, key: str) -> bool:
    v = row.get(key)
    return v is None or (isinstance(v, str) and v.strip() == "")


def validate_row(row, devices: dict, now: datetime) -> RowResult:
    """Validasi satu baris. devices: device_id -> (room_id, status)."""
    if not isinstance(row, dict):
        return RowResult(row, None, "MISSING_FIELD", "baris bukan objek")
    missing = [k for k in REQUIRED_FIELDS if _missing(row, k)]
    if missing:
        return RowResult(row, None, "MISSING_FIELD", ",".join(missing))
    try:
        ts = parse_timestamp(row["recorded_at"])
    except ValueError as e:
        return RowResult(row, None, "BAD_TIMESTAMP", str(e))
    if ts > now + MAX_FUTURE:
        return RowResult(row, None, "BAD_TIMESTAMP", "lebih dari 5 menit di masa depan")
    try:
        temp = parse_temperature(row["temperature_c"])
    except ValueError as e:
        return RowResult(row, None, "INVALID_TEMP", str(e))
    if not (TEMP_MIN <= temp <= TEMP_MAX):
        return RowResult(row, None, "INVALID_TEMP", f"{temp} di luar 0..60")
    temp = temp.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    dev = devices.get(str(row["device_id"]))
    if dev is None:
        return RowResult(row, None, "UNKNOWN_DEVICE", str(row["device_id"]))
    room_id, status = dev
    if status != "active":
        return RowResult(row, None, "INACTIVE_DEVICE", str(row["device_id"]))
    clean = CleanRow(str(row["event_id"]), str(row["device_id"]), room_id, ts, temp)
    return RowResult(row, clean)


def process_rows(rows: Iterable, devices: dict, now: datetime, seen: dict) -> list:
    """Validasi lalu deduplikasi. `seen` (event_id -> fingerprint) dimutakhirkan di tempat,
    sehingga pemanggilan ulang dengan data yang sama tidak menggandakan hasil (idempoten).
    Aturan: yang pertama masuk menang; isi identik -> DUPLICATE; isi beda -> ID_CONFLICT."""
    out = []
    for row in rows:
        res = validate_row(row, devices, now)
        if res.clean is not None:
            c = res.clean
            fp = fingerprint(c.device_id, c.recorded_at, c.temperature_c)
            prev = seen.get(c.event_id)
            if prev is None:
                seen[c.event_id] = fp
            elif prev == fp:
                res = RowResult(row, None, "DUPLICATE", c.event_id)
            else:
                res = RowResult(row, None, "ID_CONFLICT", c.event_id)
        out.append(res)
    return out


def aggregate(clean_rows: Iterable[CleanRow]) -> list:
    """Rata-rata, min, max, dan jumlah per ruang (pembulatan half-up 2 desimal)."""
    acc: dict = {}
    for c in clean_rows:
        a = acc.setdefault(c.room_id, [0, Decimal(0), c.temperature_c, c.temperature_c])
        a[0] += 1
        a[1] += c.temperature_c
        a[2] = min(a[2], c.temperature_c)
        a[3] = max(a[3], c.temperature_c)
    q = Decimal("0.01")
    return [
        {"room_id": r, "n_events": n, "avg_temp_c": (s / n).quantize(q, rounding=ROUND_HALF_UP),
         "min_temp_c": mn, "max_temp_c": mx}
        for r, (n, s, mn, mx) in sorted(acc.items())
    ]
