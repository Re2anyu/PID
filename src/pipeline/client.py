"""Klien REST API berhalaman: retry (full jitter), refresh token, JSON rusak, 429 Retry-After.

Transport diinjeksi agar seluruh skenario kegagalan (Laporan 4.2) bisa diuji tanpa jaringan.
transport(page, token) -> (status:int, headers:dict, body:str); boleh raise TimeoutError.
"""
from __future__ import annotations

import json
import socket
import urllib.error
import urllib.request

from .backoff import MAX_RETRIES, full_jitter

MAX_RETRY_AFTER = 300.0


class AuthError(Exception):
    pass


class PageFailed(Exception):
    def __init__(self, page: int, reason: str):
        super().__init__(f"page {page}: {reason}")
        self.page, self.reason = page, reason


class TokenManager:
    def __init__(self, refresh_fn, initial: str = ""):
        self._refresh_fn, self.token = refresh_fn, initial

    def refresh(self):
        try:
            self.token = self._refresh_fn()
        except Exception as e:  # kegagalan refresh = kegagalan autentikasi
            raise AuthError(f"refresh token gagal: {e}")


class HttpTransport:
    """Transport nyata berbasis urllib (tanpa dependensi). Timeout 10 detik (Laporan 4.2)."""

    def __init__(self, base_url: str, page_size: int = 4, timeout: float = 10.0):
        self.base_url, self.page_size, self.timeout = base_url.rstrip("/"), page_size, timeout

    def __call__(self, page: int, token: str):
        req = urllib.request.Request(
            f"{self.base_url}/readings?page={page}&page_size={self.page_size}",
            headers={"Authorization": f"Bearer {token}"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read().decode(errors="replace")
        except (socket.timeout, TimeoutError):
            raise TimeoutError("timeout")
        except urllib.error.URLError as e:
            if isinstance(e.reason, (socket.timeout, TimeoutError)):
                raise TimeoutError("timeout")
            raise TimeoutError(f"koneksi gagal: {e.reason}")  # diperlakukan sebagai gangguan sementara


def fetch_page(page, transport, tokens, sleep, rng, log=None, save_raw=None, max_retries=MAX_RETRIES):
    """Ambil satu halaman. Mengembalikan payload dict atau raise AuthError / PageFailed."""
    retries, refreshed, json_retried = 0, False, False

    def backoff(reason):
        nonlocal retries
        if retries >= max_retries:
            raise PageFailed(page, reason)
        w = full_jitter(retries, rng)
        if log:
            log.warning("retry", extra={"ctx": {"page": page, "reason": reason, "attempt": retries + 1, "wait_s": round(w, 3)}})
        sleep(w)
        retries += 1

    while True:
        try:
            status, headers, body = transport(page, tokens.token)
        except TimeoutError:
            backoff("TIMEOUT")
            continue
        if status == 401:
            if refreshed:
                raise AuthError("401 setelah refresh token")
            tokens.refresh()
            refreshed = True
            continue
        if status == 403:
            raise AuthError("403 forbidden")
        if status == 429:
            if retries >= max_retries:
                raise PageFailed(page, "RATE_LIMIT")
            ra = {k.lower(): v for k, v in headers.items()}.get("retry-after")
            try:
                wait = min(max(float(ra), 0.0), MAX_RETRY_AFTER)
            except (TypeError, ValueError):
                wait = full_jitter(retries, rng)
            sleep(wait)
            retries += 1
            continue
        if 500 <= status < 600:
            backoff(f"HTTP_{status}")
            continue
        if status != 200:
            raise PageFailed(page, f"HTTP_{status}")  # 4xx lain tidak diulang
        try:
            payload = json.loads(body)
            if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
                raise ValueError("struktur respons tidak sesuai kontrak")
            return payload
        except ValueError:
            if save_raw:
                save_raw(page, body)  # respons mentah disimpan untuk audit
            if json_retried:
                raise PageFailed(page, "INVALID_JSON")
            json_retried = True
