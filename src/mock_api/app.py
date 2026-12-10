"""Mock REST API sensor suhu (data sintesis) dengan fault injection untuk uji kegagalan.

Endpoint:  POST /auth/token  | GET /readings?page=&page_size=  | POST /admin/fault (X-Admin-Key)
Dataset:   DATA_FILE (default tests/data/golden_pages.json, di-flatten ulang sesuai page_size)
"""
import json
import os
import secrets
import time

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, PlainTextResponse

app = FastAPI(title="Mock Temperature API")
DATA_FILE = os.getenv("DATA_FILE", "/data/golden_pages.json")
CLIENT_ID, CLIENT_SECRET = os.environ["API_CLIENT_ID"], os.environ["API_CLIENT_SECRET"]
ADMIN_KEY = os.environ["API_ADMIN_KEY"]
TIMEOUT_SLEEP = float(os.getenv("TIMEOUT_SLEEP_S", "15"))

VALID_TOKENS: set = set()
FAULT: dict = {"mode": "none", "page": None, "count": 0}


def rows():
    raw = json.load(open(DATA_FILE))
    return [r for p in raw["pages"] for r in p["data"]] if isinstance(raw, dict) else raw


@app.post("/auth/token")
def token(body: dict):
    if body.get("client_id") != CLIENT_ID or body.get("client_secret") != CLIENT_SECRET:
        raise HTTPException(401, "invalid client")
    t = secrets.token_urlsafe(24)
    VALID_TOKENS.add(t)
    return {"token": t}


@app.post("/admin/fault")
def set_fault(body: dict, x_admin_key: str = Header(default="")):
    """mode: none|timeout|500|429|bad_json|empty|expire_token|forbidden ; page: halaman target (None=semua); count: berapa kali."""
    if x_admin_key != ADMIN_KEY:
        raise HTTPException(403, "admin key salah")
    FAULT.update({"mode": body.get("mode", "none"), "page": body.get("page"), "count": int(body.get("count", 1))})
    if FAULT["mode"] == "expire_token":
        VALID_TOKENS.clear()
    return FAULT


@app.get("/health")
def health():
    return {"ok": True}


@app.get("/readings")
def readings(page: int = 1, page_size: int = 4, authorization: str = Header(default="")):
    tok = authorization.removeprefix("Bearer ").strip()
    if FAULT["mode"] == "forbidden":
        return JSONResponse({"error": "forbidden"}, status_code=403)
    if tok not in VALID_TOKENS:
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    hit = FAULT["mode"] not in ("none", "expire_token") and FAULT["count"] > 0 and FAULT["page"] in (None, page)
    if hit:
        FAULT["count"] -= 1
        m = FAULT["mode"]
        if m == "timeout":
            time.sleep(TIMEOUT_SLEEP)
        elif m == "500":
            return JSONResponse({"error": "boom"}, status_code=500)
        elif m == "429":
            return JSONResponse({"error": "slow down"}, status_code=429, headers={"Retry-After": "2"})
        elif m == "bad_json":
            return PlainTextResponse("<html>gateway error</html>")
        elif m == "empty":
            return {"page": page, "data": [], "next_page": page + 1, "has_more": True}
    data = rows()
    chunk = data[(page - 1) * page_size: page * page_size]
    more = page * page_size < len(data)
    return {"page": page, "data": chunk, "next_page": page + 1 if more else None, "has_more": more}
