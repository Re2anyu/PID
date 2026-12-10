"""Uji integrasi alur batch (ingest -> transform -> publish) dengan transport palsu: skenario BAB IV laporan."""
import json
import unittest
from decimal import Decimal

from src.pipeline.run import run_all
from tests.helpers import NOW, FakeTransport, golden_pages, make_store, numbered_pages, tokens

PAGES = {p["page"]: p for p in golden_pages()}


def go(store, transport, tk=None):
    sleeps = []
    out, rep = run_all(store, "src", transport, tk or tokens(), sleep=sleeps.append, rng=lambda: 1.0, now_fn=lambda: NOW)
    return out, rep, sleeps


class HappyPath(unittest.TestCase):
    def test_golden_complete(self):
        st = make_store()
        out, rep, _ = go(st, FakeTransport(PAGES))
        self.assertEqual(out.status, "COMPLETE")
        self.assertEqual(out.pages_ok, [1, 2])
        self.assertEqual([(r["room_id"], r["n_events"], r["avg_temp_c"]) for r in rep], [("R1", 2, Decimal("27.00")), ("R2", 1, Decimal("22.50"))])
        reasons = sorted(q["reason"] for q in st.quarantine)
        self.assertEqual(reasons, ["DUPLICATE", "ID_CONFLICT", "INVALID_TEMP", "UNKNOWN_DEVICE"])
        self.assertEqual(st.runs[1]["rows_staged"], 7)
        self.assertEqual(st.runs[1]["rows_clean"], 3)
        self.assertEqual(st.runs[1]["rows_quarantine"], 4)  # tidak ada baris yang hilang: 3 + 4 = 7

    def test_rerun_is_idempotent(self):
        st = make_store()
        go(st, FakeTransport(PAGES))
        out, rep, _ = go(st, FakeTransport(PAGES))  # run kedua mengambil ulang semua halaman
        self.assertEqual(out.status, "COMPLETE")
        self.assertEqual(len(st.clean), 3)
        self.assertEqual([r["avg_temp_c"] for r in rep], [Decimal("27.00"), Decimal("22.50")])
        # run 1: e1 dup (1). run 2 mengirim ulang 7 baris: e1, e2, e3, e1 -> DUPLICATE (4); e3 isi beda -> ID_CONFLICT
        self.assertEqual(sum(1 for q in st.quarantine if q["reason"] == "DUPLICATE"), 1 + 4)


class PaginationEdge(unittest.TestCase):
    def test_empty_first_page_is_failed_and_no_report(self):
        st = make_store()
        out, rep, _ = go(st, FakeTransport({1: {"data": [], "has_more": False, "next_page": None}}))
        self.assertEqual(out.status, "FAILED")
        self.assertIsNone(rep)
        self.assertEqual(st.reports, [])

    def test_empty_middle_page_recovers_after_one_retry(self):
        pages = numbered_pages(3)
        empty = json.dumps({"page": 2, "data": [], "has_more": True, "next_page": 3})
        t = FakeTransport(pages, {2: [empty, json.dumps(pages[2])]})
        out, rep, _ = go(make_store(), t)
        self.assertEqual(out.status, "COMPLETE")
        self.assertEqual(t.calls, [1, 2, 2, 3])

    def test_empty_middle_page_persistent_is_partial(self):
        pages = numbered_pages(3)
        empty = json.dumps({"page": 2, "data": [], "has_more": True, "next_page": 3})
        t = FakeTransport(pages, {2: [empty]})
        out, rep, _ = go(make_store(), t)
        self.assertEqual(out.status, "PARTIAL")
        self.assertEqual(out.pages_failed, [(2, "EMPTY_ANOMALY")])
        self.assertEqual(t.calls, [1, 2, 2])  # hanya satu pengulangan

    def test_empty_last_page_with_end_marker_is_normal_end(self):
        pages = numbered_pages(2)
        pages[2] = {"page": 2, "data": [], "has_more": False, "next_page": None}
        out, rep, _ = go(make_store(), FakeTransport(pages))
        self.assertEqual(out.status, "COMPLETE")

    def test_end_marker_conflict_is_partial(self):
        pages = numbered_pages(2)
        pages[1]["has_more"], pages[1]["next_page"] = False, 2
        out, _, _ = go(make_store(), FakeTransport(pages))
        self.assertEqual(out.status, "PARTIAL")
        self.assertEqual(out.pages_failed[0][1], "END_MARKER_CONFLICT")

    def test_overlapping_pages_do_not_double_count(self):
        pages = numbered_pages(2)
        pages[2]["data"].append(dict(pages[1]["data"][0]))  # halaman 2 mengulang baris halaman 1
        st = make_store()
        out, rep, _ = go(st, FakeTransport(pages))
        self.assertEqual(rep[0]["n_events"], 4)
        self.assertEqual([q["reason"] for q in st.quarantine], ["DUPLICATE"])


class FailureScenarios(unittest.TestCase):
    def test_timeout_retries_3_times_then_partial_with_checkpoint_and_resume(self):
        """Skenario persis BAB 4.4: 5 halaman, halaman 3 timeout 4x (1 + 3 retry)."""
        pages = numbered_pages(5)
        st = make_store()
        t1 = FakeTransport(pages, {3: ["timeout"]})
        out1, rep1, sleeps = go(st, t1)
        self.assertEqual(out1.status, "PARTIAL")
        self.assertEqual(out1.pages_ok, [1, 2])
        self.assertEqual(out1.pages_failed, [(3, "TIMEOUT")])
        self.assertEqual(t1.calls, [1, 2, 3, 3, 3, 3])          # 1 percobaan + 3 retry
        self.assertEqual(sleeps, [1.0, 2.0, 4.0])                # batas atas full jitter (rng=1.0)
        self.assertEqual(st.checkpoint["src"]["last_page_ok"], 2)
        self.assertEqual(rep1[0]["n_events"], 4)                 # laporan sementara: hanya halaman 1-2
        self.assertEqual(st.reports[0]["status"], "PARTIAL")
        t2 = FakeTransport(pages)
        out2, rep2, _ = go(st, t2)
        self.assertEqual(t2.calls, [3, 4, 5])                    # lanjut dari halaman 3, bukan 1
        self.assertEqual(out2.status, "COMPLETE")
        self.assertEqual(out2.pages_ok, [1, 2, 3, 4, 5])
        self.assertEqual(st.checkpoint["src"]["last_page_ok"], 5)
        self.assertEqual(rep2[0]["n_events"], 10)

    def test_checkpoint_not_reused_after_complete(self):
        st = make_store()
        go(st, FakeTransport(numbered_pages(3)))
        t = FakeTransport(numbered_pages(3))
        go(st, t)
        self.assertEqual(t.calls, [1, 2, 3])

    def test_5xx_retried_then_succeeds(self):
        pages = numbered_pages(2)
        t = FakeTransport(pages, {2: [503, 500, json.dumps(pages[2])]})
        out, _, sleeps = go(make_store(), t)
        self.assertEqual(out.status, "COMPLETE")
        self.assertEqual(len(sleeps), 2)

    def test_401_refreshes_token_once_then_succeeds(self):
        pages = numbered_pages(1)
        t = FakeTransport(pages, {1: [401, json.dumps(pages[1])]})
        out, _, _ = go(make_store(), t)
        self.assertEqual(out.status, "COMPLETE")
        self.assertEqual(t.tokens, ["tok1", "tok2"])

    def test_401_after_refresh_is_failed_without_loop(self):
        t = FakeTransport(numbered_pages(2), {1: [401]})
        st = make_store()
        out, rep, _ = go(st, t)
        self.assertEqual(out.status, "FAILED")
        self.assertEqual(len(t.calls), 2)  # awal + 1 setelah refresh, tidak ada retry berulang
        self.assertIsNone(rep)

    def test_403_fails_immediately(self):
        t = FakeTransport(numbered_pages(2), {1: [403]})
        out, _, _ = go(make_store(), t)
        self.assertEqual((out.status, len(t.calls)), ("FAILED", 1))

    def test_429_honours_retry_after(self):
        pages = numbered_pages(1)
        t = FakeTransport(pages, {1: [(429, {"Retry-After": "7"}, ""), json.dumps(pages[1])]})
        out, _, sleeps = go(make_store(), t)
        self.assertEqual((out.status, sleeps), ("COMPLETE", [7.0]))

    def test_invalid_json_retried_once_raw_saved(self):
        pages = numbered_pages(1)
        t = FakeTransport(pages, {1: ["<html>oops", json.dumps(pages[1])]})
        st = make_store()
        out, _, _ = go(st, t)
        self.assertEqual(out.status, "COMPLETE")
        self.assertEqual(st.raw, [(1, 1, "<html>oops")])

    def test_invalid_json_twice_marks_page_failed(self):
        pages = numbered_pages(3)
        t = FakeTransport(pages, {2: ["not json"]})
        st = make_store()
        out, _, _ = go(st, t)
        self.assertEqual((out.status, out.pages_failed), ("PARTIAL", [(2, "INVALID_JSON")]))
        self.assertEqual(len(st.raw), 2)

    def test_metadata_down_keeps_staging_and_recovers(self):
        st = make_store()
        st.devices_available = False
        out, rep, _ = go(st, FakeTransport(PAGES))
        self.assertEqual(out.status, "PARTIAL")
        self.assertIn("METADATA_UNAVAILABLE", out.note)
        self.assertIsNone(rep)
        self.assertEqual(len(st.staging), 7)          # data tidak hilang
        self.assertEqual(len(st.clean), 0)
        st.devices_available = True                   # DB pulih -> run berikutnya memproses staging yang tertunda
        out2, rep2, _ = go(st, FakeTransport(PAGES))
        self.assertEqual(out2.status, "COMPLETE")
        self.assertEqual([r["avg_temp_c"] for r in rep2], [Decimal("27.00"), Decimal("22.50")])

    def test_timeout_on_first_page_is_failed(self):
        out, rep, _ = go(make_store(), FakeTransport(numbered_pages(2), {1: ["timeout"]}))
        self.assertEqual((out.status, rep), ("FAILED", None))


if __name__ == "__main__":
    unittest.main()
