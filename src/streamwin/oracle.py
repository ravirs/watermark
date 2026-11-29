"""Reference oracle: a deliberately naive re-implementation of the same arrival/lateness rules.

For every arrival it recomputes the watermark from scratch over the whole prefix (O(n^2)), brute-forces window
membership, and aggregates accepted (event, window) pairs. Used only for correctness parity on small traces.
"""
from __future__ import annotations


def _wm(prefix: list[dict], parts, disorder: int) -> float:
    best = float("-inf")
    for i in range(len(prefix) + 1):            # WM is the running max of per-prefix candidates
        seen, idle, ended = {}, set(), set()
        for r in prefix[:i]:
            p = r["partition"]
            if r.get("control") == "idle":
                idle.add(p)
            elif r.get("control") == "end":
                ended.add(p)
            else:
                seen[p] = max(seen.get(p, r["ts"]), r["ts"])
                idle.discard(p)
        active = [p for p in parts if p not in idle and p not in ended]
        if not active:
            cand = float("inf") if set(parts) <= ended else float("-inf")
        elif any(p not in seen for p in active):
            cand = float("-inf")
        else:
            cand = min(seen[p] - disorder for p in active)
        best = max(best, cand)
    return best


def oracle(records: list[dict], size: int, slide: int, disorder: int, lateness: int, parts) -> tuple[dict, list]:
    windows: dict[tuple, list] = {}
    late = []
    for i, r in enumerate(records):
        if "control" in r:
            continue
        wm = _wm(records[:i], parts, disorder)
        ts = r["ts"]
        for k in range(ts // slide - size // slide - 2, ts // slide + 2):
            start = k * slide
            if not start <= ts < start + size:
                continue
            if wm >= start + size + lateness:
                late.append((r["partition"], r["offset"], r["id"], start))
            else:
                w = windows.setdefault((r["key"], start, start + size), [0, 0])
                w[0] += 1
                w[1] += r["value"]
    return {k: tuple(v) for k, v in windows.items()}, sorted(late)
