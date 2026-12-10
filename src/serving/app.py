"""Data serving: REST API laporan + dashboard HTML + endpoint /metrics (Prometheus).
Autentikasi: header X-API-Key (kecuali /health, /metrics yang hanya terbuka di jaringan internal docker)."""
import hmac
import os
import time

import psycopg2
import psycopg2.extras
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse, PlainTextResponse

app = FastAPI(title="Temperature Report API")
API_KEY = os.environ["SERVING_API_KEY"]


def db():
    return psycopg2.connect(host=os.getenv("DB_HOST", "postgres"), dbname=os.getenv("DB_NAME", "monitoring"),
                            user=os.getenv("READER_DB_USER", "report_reader"), password=os.environ["READER_DB_PASSWORD"],
                            connect_timeout=5)


def auth(x_api_key: str = Header(default="")):
    if not hmac.compare_digest(x_api_key, API_KEY):
        raise HTTPException(401, "API key tidak valid")


def q(sql, args=()):
    with db() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, args)
        return cur.fetchall()


@app.get("/health")
def health():
    q("SELECT 1")
    return {"ok": True}


@app.get("/report", dependencies=[Depends(auth)])
def report():
    """Laporan terbaru beserta status kelengkapan. Hanya run COMPLETE/PARTIAL yang punya laporan."""
    run = q("SELECT r.run_id, r.status, r.pages_ok, r.pages_failed, r.note, r.finished_at FROM pipeline_run r "
            "WHERE r.run_id = (SELECT max(run_id) FROM report_avg_temp)")
    if not run:
        raise HTTPException(404, "belum ada laporan")
    rows = q("SELECT a.room_id, m.room_name, a.n_events, a.avg_temp_c, a.min_temp_c, a.max_temp_c, a.generated_at "
             "FROM report_avg_temp a JOIN room m USING (room_id) WHERE a.run_id=%s ORDER BY a.room_id", (run[0]["run_id"],))
    r = run[0]
    r["complete"] = r["status"] == "COMPLETE"
    if not r["complete"]:
        r["warning"] = "Data belum lengkap; angka belum mencakup halaman yang gagal."
    return {"run": r, "rooms": rows}


@app.get("/quality", dependencies=[Depends(auth)])
def quality():
    return {"quarantine_by_reason": q("SELECT reject_reason, count(*) AS n FROM quarantine_reading GROUP BY 1 ORDER BY 2 DESC"),
            "stream_quarantine_by_reason": q("SELECT reject_reason, count(*) AS n FROM stream_quarantine GROUP BY 1 ORDER BY 2 DESC"),
            "clean_rows": q("SELECT count(*) AS n FROM clean_reading")[0]["n"]}


@app.get("/runs", dependencies=[Depends(auth)])
def runs(limit: int = 20):
    return q("SELECT run_id,status,started_at,finished_at,pages_ok,pages_failed,note,rows_staged,rows_clean,rows_quarantine "
             "FROM pipeline_run ORDER BY run_id DESC LIMIT %s", (min(limit, 200),))


@app.get("/stream/latest", dependencies=[Depends(auth)])
def stream_latest():
    return q("SELECT window_start, window_end, room_id, n_events, avg_temp_c FROM stream_window_avg ORDER BY window_start DESC, room_id LIMIT 50")


@app.get("/metrics", response_class=PlainTextResponse)
def metrics():
    L = []
    def g(name, help_, rows):
        L.append(f"# HELP {name} {help_}\n# TYPE {name} gauge")
        L.extend(rows)
    try:
        last = q("SELECT run_id,status,rows_staged,rows_clean,rows_quarantine, "
                 "EXTRACT(EPOCH FROM (finished_at-started_at)) AS dur, EXTRACT(EPOCH FROM finished_at) AS fin "
                 "FROM pipeline_run WHERE status<>'RUNNING' ORDER BY run_id DESC LIMIT 1")
        g("pipeline_db_up", "1 jika database dapat dibaca", ["pipeline_db_up 1"])
        if last:
            r = last[0]
            g("pipeline_last_run_status", "status run terakhir (label status)", [f'pipeline_last_run_status{{status="{r["status"]}"}} 1'])
            g("pipeline_last_run_rows", "jumlah baris run terakhir", [f'pipeline_last_run_rows{{kind="{k}"}} {r[f"rows_{k}"]}' for k in ("staged", "clean", "quarantine")])
            g("pipeline_last_run_duration_seconds", "durasi run terakhir", [f"pipeline_last_run_duration_seconds {float(r['dur'] or 0)}"])
            g("pipeline_last_run_finished_timestamp", "waktu selesai run terakhir", [f"pipeline_last_run_finished_timestamp {float(r['fin'] or 0)}"])
            g("pipeline_last_run_throughput_rows_per_s", "throughput run terakhir",
              [f"pipeline_last_run_throughput_rows_per_s {float(r['rows_staged']) / max(float(r['dur'] or 0), 0.001)}"])
        g("pipeline_runs_total", "jumlah run per status", [f'pipeline_runs_total{{status="{x["status"]}"}} {x["n"]}' for x in q("SELECT status, count(*) AS n FROM pipeline_run GROUP BY 1")])
        g("pipeline_quarantine_total", "baris karantina per alasan", [f'pipeline_quarantine_total{{reason="{x["reject_reason"]}"}} {x["n"]}' for x in q("SELECT reject_reason, count(*) AS n FROM quarantine_reading GROUP BY 1")])
    except Exception:
        g("pipeline_db_up", "1 jika database dapat dibaca", ["pipeline_db_up 0"])
    return "\n".join(L) + "\n"


DASH = """<!doctype html><meta charset=utf-8><title>Monitoring Suhu Ruang</title>
<style>body{font:16px system-ui;margin:2rem auto;max-width:820px;padding:0 1rem}
.b{padding:.6rem 1rem;border-radius:8px;margin:1rem 0;font-weight:600}.COMPLETE{background:#d9f2e1}.PARTIAL{background:#ffe9b8}.FAILED{background:#f8d0d0}
.row{display:flex;align-items:center;gap:1rem;margin:.4rem 0}.bar{height:22px;background:#3b82f6;border-radius:4px}
table{border-collapse:collapse;width:100%}td,th{border:1px solid #ccc;padding:.3rem .6rem;text-align:left}</style>
<h1>Rata-rata Suhu per Ruang</h1>
<input id=k type=password placeholder="X-API-Key"> <button onclick="go()">Muat</button>
<div id=s class=b style=display:none></div><div id=r></div><h2>Karantina per alasan</h2><div id=q></div>
<script>
async function go(){const h={'X-API-Key':k.value};
const rp=await fetch('/report',{headers:h});if(!rp.ok){r.textContent='Gagal: '+rp.status;return}
const d=await rp.json(),R=d.run;s.style.display='block';s.className='b '+R.status;
s.textContent='Run '+R.run_id+' - '+R.status+(R.complete?'':' - '+d.run.warning)+(R.pages_failed&&R.pages_failed!='[]'?' | halaman gagal: '+R.pages_failed:'');
r.innerHTML=d.rooms.map(x=>'<div class=row><b style=width:140px>'+x.room_name+'</b><div class=bar style="width:'+(x.avg_temp_c*6)+'px"></div>'+x.avg_temp_c+' &deg;C <small>(n='+x.n_events+', min '+x.min_temp_c+', max '+x.max_temp_c+')</small></div>').join('');
const qd=await (await fetch('/quality',{headers:h})).json();
q.innerHTML='<table><tr><th>Alasan</th><th>Jumlah</th></tr>'+qd.quarantine_by_reason.map(x=>'<tr><td>'+x.reject_reason+'</td><td>'+x.n+'</td></tr>').join('')+'</table>'}
</script>"""


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard():
    return DASH
