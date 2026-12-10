"""DAG Airflow: ingest -> transform -> publish -> spark_batch (opsional) -> notify.
Jadwal tiap 10 menit, retry task 1x, callback kegagalan mengirim alert. Status eksekusi terlihat di UI Airflow (http://localhost:8080)."""
import os
import random
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from src.pipeline.__main__ import _dsn, make_tokens
from src.pipeline.client import HttpTransport
from src.pipeline.run import alert, ingest, publish, transform, log
from src.pipeline.store import PostgresStore, StoreUnavailable

SOURCE = "temperature_api"
BASE = os.getenv("API_BASE_URL", "http://mock-api:8001")


def on_failure(ctx):
    alert("Task Airflow gagal", dag=ctx["dag"].dag_id, task=ctx["task_instance"].task_id, run=str(ctx["run_id"]))


def t_ingest(**_):
    out = ingest(PostgresStore(_dsn()), SOURCE, HttpTransport(BASE, int(os.getenv("PAGE_SIZE", "4"))), make_tokens(BASE))
    if out.status == "FAILED":
        PostgresStore(_dsn()).finish_run(out.run_id, "FAILED", out.pages_ok, out.pages_failed, out.note, {})
        raise AirflowFailException(f"ingest FAILED: {out.pages_failed} {out.note}")
    return {"run_id": out.run_id, "status": out.status, "pages_ok": out.pages_ok, "pages_failed": out.pages_failed}


def t_transform(ti, **_):
    o = ti.xcom_pull(task_ids="ingest")
    st = PostgresStore(_dsn())
    try:
        stats = transform(st, datetime.now(timezone.utc), o["run_id"])
    except StoreUnavailable as e:  # data tetap aman di staging; task di-retry oleh Airflow
        st.finish_run(o["run_id"], "PARTIAL", o["pages_ok"], o["pages_failed"], f"METADATA_UNAVAILABLE: {e}", {})
        raise
    o["stats"] = {k: v for k, v in stats.items() if k != "by_reason"}
    return o


def t_publish(ti, **_):
    o = ti.xcom_pull(task_ids="transform")
    st = PostgresStore(_dsn())
    publish(st, o["run_id"], o["status"], datetime.now(timezone.utc))
    st.finish_run(o["run_id"], o["status"], o["pages_ok"], o["pages_failed"], "", o["stats"])
    log.info("run selesai", extra={"ctx": {"run_id": o["run_id"], "status": o["status"], **o["stats"]}})
    if o["status"] == "PARTIAL":
        alert("laporan PARTIAL", run_id=o["run_id"], failed=o["pages_failed"])


with DAG("temperature_pipeline", start_date=datetime(2026, 12, 1), schedule="*/10 * * * *", catchup=False, max_active_runs=1,
         default_args={"retries": 1, "retry_delay": timedelta(seconds=30), "on_failure_callback": on_failure}, tags=["pid", "iot"]) as dag:
    ingest_t = PythonOperator(task_id="ingest", python_callable=t_ingest)
    transform_t = PythonOperator(task_id="transform", python_callable=t_transform)
    publish_t = PythonOperator(task_id="publish", python_callable=t_publish)
    spark_t = BashOperator(task_id="spark_batch_check", retries=0, trigger_rule=TriggerRule.ALL_SUCCESS,
                           bash_command="curl -fsS http://spark-master:8080 >/dev/null && echo 'spark master up' || echo 'spark tidak aktif, dilewati'")
    ingest_t >> transform_t >> publish_t >> spark_t
