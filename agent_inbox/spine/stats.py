#!/usr/bin/env python3
"""Sequential anytime-valid statistics helpers for live-field evaluation (e-processes, CUSUM, Howard/Ville CS).

Run directly (`python3 -m agent_inbox.spine.stats`) for closed-form bounds and seeded simulations.
"""
from __future__ import annotations

import math
import random

try:
    from . import core
except ImportError:
    import core

BAR = 20  # 1/alpha for alpha = 0.05
ALTS = [0.6, 0.7, 0.8, 0.9]  # alternatives for paired-win e-process
MALT = [0.06, 0.10, 0.20]  # alternatives for defect-rate CUSUM monitor


def kl(p: float, q: float) -> float:
    return p * math.log(p / q) + (1 - p) * math.log((1 - p) / (1 - q))


def crossing(draw, p0: float, alts: list[float], bar: float, limit: int) -> int | None:
    """First trial at which the mixture e-process reaches bar, or None within `limit` trials."""
    es = [1.0] * len(alts)
    for i in range(1, limit + 1):
        x = draw()
        es = [e * ((p1 / p0) if x else ((1 - p1) / (1 - p0))) for e, p1 in zip(es, alts)]
        if sum(es) / len(es) >= bar:
            return i
    return None


def pct(xs: list[int], q: float) -> int:
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))]


def cusum(q_before: float, q_after: float, change_at: int, bar: float, limit: int, rng: random.Random | None = None) -> int | None:
    """Restarting (CUSUM) e-detector: each alternative's statistic is floored at 1. Returns alarm index or None."""
    r = rng or random.Random(20261122)
    ws = [1.0] * len(MALT)
    for i in range(1, limit + 1):
        x = r.random() < (q_after if i > change_at else q_before)
        ws = [max(1.0, w) * ((p1 / 0.02) if x else ((1 - p1) / 0.98)) for w, p1 in zip(ws, MALT)]
        if max(ws) >= bar:
            return i
    return None


def demo() -> None:
    rnd = random.Random(20261122)
    print("== closed forms ==")
    print(f"0.999^100 = {0.999 ** 100:.4f}  (a 1-in-1000 hazard is missed by 100 clean runs {100 * 0.999 ** 100:.1f}% of the time)")
    for n in (100, 720, 3000):
        print(f"zero failures in {n:5d} trials: 95% upper bound = {1 - 0.05 ** (1 / n):.5f}")
    print("\n== Howard/Ville variance-sensitive confidence sequences ==")
    ex_promote = core.confidence_sequence([(1, 0)] * 26 + [(1, 1)] * 14, j=1)
    ex_delete = core.confidence_sequence([(1, 1)] * 320, j=1)
    ex_missing = core.confidence_sequence([(1, 0)] * 20 + [(None, 0)] * 5 + [(1, None)] * 5, j=2)
    print(f"j=1, 26 wins + 14 ties: L={ex_promote['L']:.4f}, U={ex_promote['U']:.4f}, decision={ex_promote['decision']}")
    print(f"j=1, 320 ties (V=0):    L={ex_delete['L']:.4f}, U={ex_delete['U']:.4f}, decision={ex_delete['decision']}")
    print(f"j=2, 20 wins + 10 partial: L={ex_missing['L']:.4f}, U={ex_missing['U']:.4f}, V={ex_missing['V']:.1f}")
    false = sum(crossing(lambda: rnd.random() < 0.5, 0.5, ALTS, BAR, 500) is not None for _ in range(1000))
    print(f"null e-process false crossing (bar={BAR}, 1000 runs): {false}/1000 = {false / 1000:.4f} (Ville bound <= {1 / BAR:.2f})")


if __name__ == "__main__":
    demo()
