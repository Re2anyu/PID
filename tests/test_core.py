import unittest
from decimal import Decimal

from src.pipeline.core import aggregate, process_rows, validate_row
from tests.helpers import DEVICES, NOW, golden_pages


class GoldenDataset(unittest.TestCase):
    def setUp(self):
        rows = [r for p in golden_pages() for r in p["data"]]
        self.rows = rows
        self.results = process_rows(rows, DEVICES, NOW, {})

    def test_row_count(self):
        self.assertEqual(len(self.rows), 7)
        self.assertEqual(len(golden_pages()), 2)

    def test_reasons_per_row(self):
        got = [r.reason for r in self.results]
        self.assertEqual(got, [None, None, None, "DUPLICATE", "INVALID_TEMP", "UNKNOWN_DEVICE", "ID_CONFLICT"])

    def test_first_wins_on_conflict(self):
        e3 = [r.clean for r in self.results if r.clean and r.clean.event_id == "e3"]
        self.assertEqual(len(e3), 1)
        self.assertEqual(e3[0].temperature_c, Decimal("22.50"))

    def test_report_matches_manual_calculation(self):
        rep = aggregate(r.clean for r in self.results if r.clean)
        self.assertEqual(rep, [
            {"room_id": "R1", "n_events": 2, "avg_temp_c": Decimal("27.00"), "min_temp_c": Decimal("26.00"), "max_temp_c": Decimal("28.00")},
            {"room_id": "R2", "n_events": 1, "avg_temp_c": Decimal("22.50"), "min_temp_c": Decimal("22.50"), "max_temp_c": Decimal("22.50")},
        ])

    def test_naive_average_is_misleading(self):
        naive = sum(Decimal(str(r["temperature_c"])) for r in self.rows) / 7
        self.assertAlmostEqual(float(naive), 37.21, places=2)

    def test_idempotent_second_pass(self):
        seen = {}
        process_rows(self.rows, DEVICES, NOW, seen)
        again = process_rows(self.rows, DEVICES, NOW, seen)
        self.assertTrue(all(r.clean is None for r in again))  # tidak ada baris bersih ganda


def v(**kw):
    base = {"event_id": "z", "device_id": "D1", "recorded_at": "2026-12-01T08:00:00+07:00", "temperature_c": 25}
    base.update(kw)
    return validate_row(base, DEVICES, NOW)


class EdgeCases(unittest.TestCase):
    def test_missing_fields(self):
        for k in ("event_id", "device_id", "recorded_at", "temperature_c"):
            for val in (None, "", "  "):
                self.assertEqual(v(**{k: val}).reason, "MISSING_FIELD", (k, val))
        self.assertEqual(validate_row({"event_id": "a"}, DEVICES, NOW).reason, "MISSING_FIELD")
        self.assertEqual(validate_row("bukan objek", DEVICES, NOW).reason, "MISSING_FIELD")

    def test_bad_timestamp(self):
        for bad in ("kemarin", "2026-13-45T00:00:00Z", "2026-12-01T08:00:00", 12345):  # tanpa zona = ditolak
            self.assertEqual(v(recorded_at=bad).reason, "BAD_TIMESTAMP", bad)

    def test_future_tolerance_5_minutes(self):
        self.assertIsNone(v(recorded_at="2026-12-01T03:05:00Z").reason)        # tepat +5 menit: boleh
        self.assertEqual(v(recorded_at="2026-12-01T03:05:01Z").reason, "BAD_TIMESTAMP")

    def test_temperature_boundaries(self):
        self.assertIsNone(v(temperature_c=0).reason)
        self.assertIsNone(v(temperature_c=60).reason)
        self.assertIsNone(v(temperature_c="25.5").reason)
        for bad in (-0.01, 60.01, 99, "abc", "NaN", "Infinity", True):
            self.assertEqual(v(temperature_c=bad).reason, "INVALID_TEMP", bad)

    def test_rounding_half_up(self):
        self.assertEqual(v(temperature_c="25.125").clean.temperature_c, Decimal("25.13"))

    def test_unknown_and_inactive_device(self):
        self.assertEqual(v(device_id="D9").reason, "UNKNOWN_DEVICE")
        self.assertEqual(v(device_id="D4").reason, "INACTIVE_DEVICE")

    def test_utc_and_offset_are_same_instant(self):
        a = process_rows([{"event_id": "q", "device_id": "D1", "recorded_at": "2026-12-01T01:00:00Z", "temperature_c": 25},
                          {"event_id": "q", "device_id": "D1", "recorded_at": "2026-12-01T08:00:00+07:00", "temperature_c": 25.0}],
                         DEVICES, NOW, {})
        self.assertEqual([r.reason for r in a], [None, "DUPLICATE"])

    def test_aggregate_empty(self):
        self.assertEqual(aggregate([]), [])


if __name__ == "__main__":
    unittest.main()
