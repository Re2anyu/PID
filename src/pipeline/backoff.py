"""Exponential backoff dengan Full Jitter (Laporan 4.3).

wait = random(0, min(cap, base * 2**n)), n dimulai dari 0.
Dengan base=1, cap=30, 3 percobaan ulang: batas atas 1, 2, 4 detik (cap 30 tidak pernah tercapai).
"""
import random

BASE = 1.0
CAP = 30.0
MAX_RETRIES = 3


def upper_bound(n: int, base: float = BASE, cap: float = CAP) -> float:
    return min(cap, base * (2 ** n))


def full_jitter(n: int, rng=random.random, base: float = BASE, cap: float = CAP) -> float:
    return rng() * upper_bound(n, base, cap)
