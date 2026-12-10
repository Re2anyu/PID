"""Orkestrasi alur batch: ingest -> transform -> publish, dengan status COMPLETE/PARTIAL/FAILED.

Keputusan desain (lihat docs/design_decisions.md):
- halaman pertama kosong -> FAILED (EMPTY_FIRST_PAGE), tidak ada laporan baru
- penanda akhir bertentangan (has_more vs next_page) -> PARTIAL (END_MARKER_CONFLICT)
- database metadata mati -> data tetap di staging, status PARTIAL (METADATA_UNAVAILABLE), tanpa laporan
- checkpoint hanya dipakai untuk resume bila status IN_PROGRESS; run baru setelah COMPLETE mulai dari halaman 1
"""
from __future__ import annotations

import json
import os
import random
import time
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone

from .backoff import full_jitter
from .client import AuthError, PageFailed, fetch_page
from .core import aggregate, process_rows
from .logging_conf import get_logger
from .store import StoreUnavailable

log = get_logger("pipeline")


@dataclass
class IngestOutcome:
    run_id: int
    status: str
    pages_ok: list = field(default_factory=list)
    pages_failed: list = field(default_factory=list)  # [(halaman, alasan)]
    note: str = ""


def alert(message: str, **ctx):
    """Alert: log ERROR + webhook opsional (ALERT_WEBHOOK_URL)."""
    log.error("ALERT " + message, extra={"ctx": ctx})
    url = os.getenv("ALERT_WEBHOOK_URL")
    if url:
        try:
            req = urllib.request.Request(url, data=json.dumps({"text": message, **ctx}, default=str).encode(),
                                         headers={"Content-Type": "application/json"})
            urllib.request.urlopen(req, timeout=5).read()
        except Exception as e:  # alert tidak boleh menjatuhkan pipeline
            log.warning("webhook gagal", extra={"ctx": {"error": str(e)}})


def decide_end(has_more, next_page) -> str:
    """END | CONTINUE | CONFLICT.
    Bila hanya satu penanda tersedia, penanda itu dipakai. Bila keduanya ada dan bertentangan -> CONFLICT."""
    has_next = next_page not in (None, "", 0)
    if has_more is None:
        return "CONTINUE" if has_next else "END"
    if has_more and has_next:
        return "CONTINUE"
    if not has_more and not has_next:
        return "END"
    return "CONFLICT"


def ingest(store, source, transport, tokens, sleep=time.sleep, rng=random.random) -> IngestOutcome:
    run_id = store.start_run(source)
    last_ok, cp_status = store.get_checkpoint(source)
    start = last_ok + 1 if cp_status == "IN_PROGRESS" else 1
    out = IngestOutcome(run_id, "RUNNING", pages_ok=list(range(1, start)))
    if start > 1:
        log.info("resume dari checkpoint", extra={"ctx": {"run_id": run_id, "start_page": start}})
    save_raw = lambda p, body: store.save_raw(run_id, p, body)
    page = start
    while True:
        try:
            payload = fetch_page(page, transport, tokens, sleep, rng, log, save_raw)
            rows = payload["data"]
            end = decide_end(payload.get("has_more"), payload.get("next_page"))
            if not rows and end == "CONTINUE" and not (page == 1 and start == 1):
                # halaman kosong di tengah: ulangi SATU kali setelah jeda (Laporan 4.1 poin 2)
                sleep(full_jitter(0, rng))
                payload = fetch_page(page, transport, tokens, sleep, rng, log, save_raw)
                rows = payload["data"]
                end = decide_end(payload.get("has_more"), payload.get("next_page"))
                if not rows and end == "CONTINUE":
                    out.pages_failed.append((page, "EMPTY_ANOMALY"))
                    break
        except AuthError as e:
            out.pages_failed.append((page, "AUTH"))
            out.status, out.note = "FAILED", f"autentikasi gagal: {e}"
            return out
        except PageFailed as e:
            out.pages_failed.append((page, e.reason))
            break
        if not rows and page == 1 and start == 1:
            out.pages_failed.append((1, "EMPTY_FIRST_PAGE"))
            out.status, out.note = "FAILED", "halaman pertama kosong"
            return out
        if rows:
            store.save_page(run_id, source, page, rows)
        out.pages_ok.append(page)
        if end == "END":
            store.mark_complete(source, run_id)
            break
        if end == "CONFLICT":
            out.pages_failed.append((page + 1, "END_MARKER_CONFLICT"))
            break
        page += 1
    if not out.pages_failed:
        out.status = "COMPLETE"
    elif out.pages_ok:
        out.status = "PARTIAL"
    else:
        out.status = "FAILED"
    return out


def transform(store, now: datetime, run_id=None) -> dict:
    """Validasi + dedup + join metadata. Raise StoreUnavailable bila metadata tidak bisa diakses."""
    devices = store.get_devices()
    seen = store.seen_events()
    staged = store.unprocessed_staging()
    results = process_rows([r for _, r in staged], devices, now, seen)
    store.write_results(run_id, [i for i, _ in staged], results)
    by_reason: dict = {}
    for r in results:
        if r.reason:
            by_reason[r.reason] = by_reason.get(r.reason, 0) + 1
    return {"rows_staged": len(staged), "rows_clean": sum(1 for r in results if r.clean),
            "rows_quarantine": sum(1 for r in results if r.reason), "by_reason": by_reason}


def publish(store, run_id: int, status: str, now: datetime) -> list:
    rows = aggregate(store.all_clean())
    store.write_report(run_id, status, rows, now)
    return rows


def run_all(store, source, transport, tokens, sleep=time.sleep, rng=random.random, now_fn=None):
    now_fn = now_fn or (lambda: datetime.now(timezone.utc))
    t0 = time.time()
    out = ingest(store, source, transport, tokens, sleep, rng)
    stats = {"rows_staged": 0, "rows_clean": 0, "rows_quarantine": 0}
    report = None
    if out.status == "FAILED":
        alert("pipeline FAILED", run_id=out.run_id, failed=out.pages_failed, note=out.note)
    else:
        try:
            stats.update(transform(store, now_fn(), out.run_id))
            report = publish(store, out.run_id, out.status, now_fn())
            if out.status == "PARTIAL":
                alert("pipeline PARTIAL: laporan tidak lengkap", run_id=out.run_id, failed=out.pages_failed)
        except StoreUnavailable as e:
            out.status, out.note = "PARTIAL", f"METADATA_UNAVAILABLE: {e}"
            alert("database metadata tidak tersedia; join ditunda", run_id=out.run_id)
    store.finish_run(out.run_id, out.status, out.pages_ok, out.pages_failed, out.note, stats)
    log.info("run selesai", extra={"ctx": {"run_id": out.run_id, "status": out.status,
             "duration_s": round(time.time() - t0, 3), **{k: v for k, v in stats.items() if k != "by_reason"}}})
    return out, report
