"""Seeded synthetic event traces with per-partition offsets, out-of-order arrivals and optional stalls."""
from __future__ import annotations

import random


def generate(n: int = 1000, partitions: int = 4, keys: int = 10, ooo: float = 0.1, max_lag: int = 30,
             seed: int = 1, stall: int | None = None, rate: float = 2.0) -> list[dict]:
    """Events arrive roughly in time order; a fraction `ooo` is delayed by up to `max_lag` seconds of event time.
    If `stall` is a partition id, that partition goes silent for the middle third, then sends an idle marker."""
    rng = random.Random(seed)
    t, raw = 0.0, []
    for i in range(n):
        t += rng.expovariate(rate)
        p = rng.randrange(partitions)
        ts = int(t) - (rng.randint(1, max_lag) if rng.random() < ooo else 0)
        raw.append({"partition": p, "id": f"e{i}", "key": f"k{rng.randrange(keys)}", "ts": max(0, ts),
                    "value": rng.randint(1, 9)})
    if stall is not None:
        lo, hi = n // 3, 2 * n // 3
        raw = [r for i, r in enumerate(raw) if not (r["partition"] == stall and lo <= i < hi)]
        raw.insert(lo, {"partition": stall, "control": "idle"})
    offsets: dict[int, int] = {}
    for r in raw:
        r["offset"] = offsets.get(r["partition"], 0)
        offsets[r["partition"]] = r["offset"] + 1
    for p in range(partitions):
        raw.append({"partition": p, "offset": offsets.get(p, 0), "control": "end"})
    return raw
