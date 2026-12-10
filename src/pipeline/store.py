"""Lapisan penyimpanan: antarmuka, implementasi in-memory (untuk uji), dan PostgreSQL."""
from __future__ import annotations

import json
from datetime import datetime, timezone

from .core import CleanRow, fingerprint


class StoreUnavailable(Exception):
    pass


class InMemoryStore:
    """Implementasi referensi dengan semantik identik PostgresStore (dipakai di tests/)."""

    def __init__(self, devices: dict | None = None):
        self.devices = devices if devices is not None else {}
        self.devices_available = True
        self.runs, self.checkpoint, self.raw = {}, {}, []
        self.staging, self.clean, self.quarantine, self.reports = [], {}, [], []
        self._run_seq = self._stg_seq = 0

    # --- run & checkpoint
    def start_run(self, source):
        self._run_seq += 1
        self.runs[self._run_seq] = {"source": source, "status": "RUNNING"}
        return self._run_seq

    def finish_run(self, run_id, status, pages_ok, pages_failed, note, stats):
        self.runs[run_id].update(status=status, pages_ok=pages_ok, pages_failed=pages_failed, note=note, **stats)

    def get_checkpoint(self, source):
        cp = self.checkpoint.get(source)
        return (cp["last_page_ok"], cp["status"]) if cp else (0, "COMPLETE")

    def save_page(self, run_id, source, page, rows):
        for r in rows:
            self._stg_seq += 1
            self.staging.append({"stg_id": self._stg_seq, "run_id": run_id, "page": page, "row": r, "processed": False})
        self.checkpoint[source] = {"last_page_ok": page, "status": "IN_PROGRESS", "run_id": run_id}

    def mark_complete(self, source, run_id):
        cp = self.checkpoint.setdefault(source, {"last_page_ok": 0})
        cp.update(status="COMPLETE", run_id=run_id)

    def save_raw(self, run_id, page, body):
        self.raw.append((run_id, page, body))

    # --- transform
    def get_devices(self):
        if not self.devices_available:
            raise StoreUnavailable("database metadata tidak tersedia")
        return dict(self.devices)

    def seen_events(self):
        return {e: fingerprint(c.device_id, c.recorded_at, c.temperature_c) for e, c in self.clean.items()}

    def unprocessed_staging(self):
        return [(s["stg_id"], s["row"]) for s in self.staging if not s["processed"]]

    def write_results(self, run_id, stg_ids, results):
        for stg_id, res in zip(stg_ids, results):
            if res.clean is not None:
                self.clean.setdefault(res.clean.event_id, res.clean)
            else:
                self.quarantine.append({"stg_id": stg_id, "run_id": run_id, "row": res.row,
                                        "reason": res.reason, "detail": res.detail})
        ids = set(stg_ids)
        for s in self.staging:
            if s["stg_id"] in ids:
                s["processed"] = True

    def all_clean(self):
        return list(self.clean.values())

    def write_report(self, run_id, status, rows, generated_at):
        for r in rows:
            self.reports.append({"run_id": run_id, "status": status, "generated_at": generated_at, **r})


class PostgresStore:
    """Implementasi PostgreSQL (psycopg2). Skema: sql/01_schema.sql."""

    def __init__(self, dsn: str):
        self.dsn = dsn

    def _conn(self):
        import psycopg2
        return psycopg2.connect(self.dsn, connect_timeout=5)

    def start_run(self, source):
        with self._conn() as c, c.cursor() as cur:
            cur.execute("INSERT INTO pipeline_run(source,status) VALUES (%s,'RUNNING') RETURNING run_id", (source,))
            return cur.fetchone()[0]

    def finish_run(self, run_id, status, pages_ok, pages_failed, note, stats):
        with self._conn() as c, c.cursor() as cur:
            cur.execute(
                """UPDATE pipeline_run SET finished_at=now(), status=%s, pages_ok=%s, pages_failed=%s, note=%s,
                   rows_staged=%s, rows_clean=%s, rows_quarantine=%s WHERE run_id=%s""",
                (status, json.dumps(pages_ok), json.dumps(pages_failed), note,
                 stats.get("rows_staged", 0), stats.get("rows_clean", 0), stats.get("rows_quarantine", 0), run_id))

    def get_checkpoint(self, source):
        with self._conn() as c, c.cursor() as cur:
            cur.execute("SELECT last_page_ok, status FROM ingest_checkpoint WHERE source=%s", (source,))
            row = cur.fetchone()
            return (row[0], row[1]) if row else (0, "COMPLETE")

    def save_page(self, run_id, source, page, rows):
        """Staging + checkpoint dalam SATU transaksi: checkpoint hanya maju bila seluruh halaman tersimpan."""
        from psycopg2.extras import Json
        with self._conn() as c, c.cursor() as cur:
            for r in rows:
                cur.execute("INSERT INTO stg_reading(run_id, source_page, payload) VALUES (%s,%s,%s)", (run_id, page, Json(r)))
            cur.execute(
                """INSERT INTO ingest_checkpoint(source,last_page_ok,status,run_id,updated_at)
                   VALUES (%s,%s,'IN_PROGRESS',%s,now())
                   ON CONFLICT (source) DO UPDATE SET last_page_ok=EXCLUDED.last_page_ok, status='IN_PROGRESS',
                   run_id=EXCLUDED.run_id, updated_at=now()""", (source, page, run_id))

    def mark_complete(self, source, run_id):
        with self._conn() as c, c.cursor() as cur:
            cur.execute(
                """INSERT INTO ingest_checkpoint(source,last_page_ok,status,run_id) VALUES (%s,0,'COMPLETE',%s)
                   ON CONFLICT (source) DO UPDATE SET status='COMPLETE', run_id=EXCLUDED.run_id, updated_at=now()""",
                (source, run_id))

    def save_raw(self, run_id, page, body):
        with self._conn() as c, c.cursor() as cur:
            cur.execute("INSERT INTO raw_response(run_id,page,body) VALUES (%s,%s,%s)", (run_id, page, body))

    def get_devices(self):
        import psycopg2
        try:
            with self._conn() as c, c.cursor() as cur:
                cur.execute("SELECT device_id, room_id, status FROM device")
                return {d: (r, s) for d, r, s in cur.fetchall()}
        except psycopg2.OperationalError as e:
            raise StoreUnavailable(str(e))

    def seen_events(self):
        with self._conn() as c, c.cursor() as cur:
            cur.execute("SELECT event_id, device_id, recorded_at, temperature_c FROM clean_reading")
            return {e: fingerprint(d, ts, t) for e, d, ts, t in cur.fetchall()}

    def unprocessed_staging(self):
        with self._conn() as c, c.cursor() as cur:
            cur.execute("SELECT stg_id, payload FROM stg_reading WHERE NOT processed ORDER BY stg_id")
            return cur.fetchall()

    def write_results(self, run_id, stg_ids, results):
        from psycopg2.extras import Json
        with self._conn() as c, c.cursor() as cur:  # satu transaksi: semua atau tidak sama sekali
            for stg_id, res in zip(stg_ids, results):
                if res.clean is not None:
                    k = res.clean
                    cur.execute(
                        """INSERT INTO clean_reading(event_id,device_id,room_id,recorded_at,temperature_c,run_id)
                           VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (event_id) DO NOTHING""",
                        (k.event_id, k.device_id, k.room_id, k.recorded_at, k.temperature_c, run_id))
                else:
                    cur.execute(
                        "INSERT INTO quarantine_reading(stg_id,run_id,payload,reject_reason,detail) VALUES (%s,%s,%s,%s,%s)",
                        (stg_id, run_id, Json(res.row), res.reason, res.detail))
            if stg_ids:
                cur.execute("UPDATE stg_reading SET processed=true WHERE stg_id = ANY(%s)", (list(stg_ids),))

    def all_clean(self):
        with self._conn() as c, c.cursor() as cur:
            cur.execute("SELECT event_id, device_id, room_id, recorded_at, temperature_c FROM clean_reading")
            return [CleanRow(*r) for r in cur.fetchall()]

    def write_report(self, run_id, status, rows, generated_at):
        with self._conn() as c, c.cursor() as cur:
            for r in rows:
                cur.execute(
                    """INSERT INTO report_avg_temp(run_id,room_id,n_events,avg_temp_c,min_temp_c,max_temp_c,generated_at,status)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                       ON CONFLICT (run_id,room_id) DO UPDATE SET n_events=EXCLUDED.n_events, avg_temp_c=EXCLUDED.avg_temp_c,
                       min_temp_c=EXCLUDED.min_temp_c, max_temp_c=EXCLUDED.max_temp_c, generated_at=EXCLUDED.generated_at,
                       status=EXCLUDED.status""",
                    (run_id, r["room_id"], r["n_events"], r["avg_temp_c"], r["min_temp_c"], r["max_temp_c"], generated_at, status))
