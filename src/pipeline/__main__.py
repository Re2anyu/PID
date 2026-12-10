"""Jalankan satu run batch: python -m src.pipeline"""
import os

from .client import HttpTransport, TokenManager
from .run import run_all
from .store import PostgresStore
import json
import urllib.request


def _dsn():
    return (f"host={os.getenv('DB_HOST','postgres')} port={os.getenv('DB_PORT','5432')} dbname={os.getenv('DB_NAME','monitoring')} "
            f"user={os.getenv('ETL_DB_USER','etl_writer')} password={os.environ['ETL_DB_PASSWORD']}")


def make_tokens(base):
    def refresh():
        body = json.dumps({"client_id": os.environ["API_CLIENT_ID"], "client_secret": os.environ["API_CLIENT_SECRET"]}).encode()
        req = urllib.request.Request(f"{base}/auth/token", data=body, headers={"Content-Type": "application/json"})
        return json.loads(urllib.request.urlopen(req, timeout=10).read())["token"]
    t = TokenManager(refresh)
    t.refresh()
    return t


if __name__ == "__main__":
    base = os.getenv("API_BASE_URL", "http://mock-api:8001")
    out, report = run_all(PostgresStore(_dsn()), "temperature_api", HttpTransport(base, int(os.getenv("PAGE_SIZE", "4"))), make_tokens(base))
    print(out.status, report)
    raise SystemExit(0 if out.status != "FAILED" else 1)
