import json
import pathlib
from datetime import datetime, timezone

from src.pipeline.client import TokenManager
from src.pipeline.store import InMemoryStore

DATA = pathlib.Path(__file__).parent / "data"
NOW = datetime(2026, 12, 1, 3, 0, tzinfo=timezone.utc)  # = 10:00 WIB, setelah semua data golden
DEVICES = {"D1": ("R1", "active"), "D2": ("R1", "active"), "D3": ("R2", "active"), "D4": ("R2", "inactive")}


def golden_pages():
    return json.loads((DATA / "golden_pages.json").read_text())["pages"]


def make_store():
    return InMemoryStore(dict(DEVICES))


class FakeTransport:
    """Transport skrip: script[page] = daftar respons berurutan; elemen: dict payload | int status | (status,hdr,body) | 'timeout'.
    Bila daftar habis, respons terakhir dipakai ulang."""

    def __init__(self, pages: dict, script: dict | None = None):
        self.pages, self.script, self.calls, self.tokens = pages, script or {}, [], []

    def __call__(self, page, token):
        self.calls.append(page)
        self.tokens.append(token)
        q = self.script.get(page)
        if q:
            item = q.pop(0) if len(q) > 1 else q[0]
            if item == "timeout":
                raise TimeoutError()
            if isinstance(item, int):
                return item, {}, ""
            if isinstance(item, tuple):
                return item
            if isinstance(item, str):
                return 200, {}, item
        return 200, {}, json.dumps(self.pages[page])


def tokens(refresh_to="tok2"):
    t = TokenManager(lambda: refresh_to, "tok1")
    return t


def numbered_pages(n_pages, rows_per_page=2):
    """n_pages halaman berisi baris valid unik (D1, 25 C)."""
    pages, k = {}, 0
    for p in range(1, n_pages + 1):
        data = []
        for _ in range(rows_per_page):
            k += 1
            data.append({"event_id": f"x{k}", "device_id": "D1", "recorded_at": f"2026-12-01T08:{k:02d}:00+07:00", "temperature_c": 25.0})
        last = p == n_pages
        pages[p] = {"page": p, "data": data, "has_more": not last, "next_page": None if last else p + 1}
    return pages
