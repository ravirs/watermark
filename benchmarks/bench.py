"""Streaming benchmark (PRD 11): 4 partitions, 1K/10K keys, 0/10/30% out-of-order, one stalled partition,
tumbling vs sliding, checkpoint intervals and disorder bounds. Reports events/s, p95 process time, peak state,
late ratio, watermark lag, checkpoint time, replay length and crash/restore parity.
Usage: python benchmarks/bench.py [--quick]
"""
import argparse
import json
import platform
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from streamwin import Config, Engine, generate  # noqa: E402


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p / 100 * len(xs)))]


def run(trace, cfg, d, tag):
    t = time.perf_counter()
    e = Engine(cfg, f"{d}/{tag}.db")
    e.run(trace)
    e.finish()
    secs = time.perf_counter() - t
    ts = [r["ts"] for r in trace if "ts" in r]
    final_wm = max(ts) - cfg.disorder
    return e, {"events_per_s": round(e.m.events / secs), "p95_us": round(pct(e.m.proc_times, 95) * 1e6, 1),
               "peak_state_windows": e.m.max_state, "late_ratio": round(e.m.late / max(1, e.m.events), 4),
               "checkpoints": e.m.checkpoints, "checkpoint_ms_avg": round(e.m.checkpoint_s / e.m.checkpoints * 1e3, 2),
               "final_windows": len(e.outputs()), "state_at_eof": len(e.windows),
               "wm_lag_s": final_wm - max(w for w in e.wm_history if w != float("inf"))}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    args = ap.parse_args()
    n = 20_000 if args.quick else 200_000
    t0, rows = time.perf_counter(), []
    with tempfile.TemporaryDirectory() as d:
        for keys in ((1000,) if args.quick else (1000, 10_000)):
            for ooo in (0.0, 0.1, 0.3):
                trace = generate(n, partitions=4, keys=keys, ooo=ooo, seed=11, stall=3, rate=5)
                for slide in (60, 15):
                    for disorder, late in ((5, 0), (30, 30)):
                        cfg = Config(60, slide, disorder, late, (0, 1, 2, 3), 1000)
                        _, m = run(trace, cfg, d, f"r{len(rows)}")
                        rows.append({"keys": keys, "ooo": ooo, "window": 60, "slide": slide, "disorder": disorder,
                                     "allowed_late": late, **m})
                        print(rows[-1])
        trace = generate(n, partitions=4, keys=1000, ooo=0.1, seed=12, rate=5)
        ckpt = []
        for every in (100, 1000, 10_000):
            cfg = Config(60, 15, 10, 10, (0, 1, 2, 3), every)
            ref, m = run(trace, cfg, d, f"ck{every}")
            crashed = Engine(cfg, f"{d}/crash{every}.db")
            crashed.run(trace[:int(len(trace) * 0.6)])
            del crashed
            t = time.perf_counter()
            resumed = Engine(cfg, f"{d}/crash{every}.db")
            resumed.run(trace)
            resumed.finish()
            ckpt.append({"checkpoint_every": every, **m, "replayed_records": len(trace) - resumed.m.replay_skipped,
                         "recovery_s": round(time.perf_counter() - t, 3),
                         "parity_after_crash": resumed.outputs() == ref.outputs()})
            print(ckpt[-1])
    lo = next(r for r in rows if r["ooo"] == 0.3 and r["disorder"] == 5 and r["slide"] == 60)
    hi = next(r for r in rows if r["ooo"] == 0.3 and r["disorder"] == 30 and r["slide"] == 60)
    targets = [
        {"name": "state returns to zero at explicit EOF", "target": "0", "met": all(r["state_at_eof"] == 0 for r in rows + ckpt),
         "actual": str(max(r["state_at_eof"] for r in rows + ckpt))},
        {"name": "recovery produces identical finalized results", "target": "all parity",
         "actual": str([c["parity_after_crash"] for c in ckpt]), "met": all(c["parity_after_crash"] for c in ckpt)},
        {"name": "hypothesis: longer disorder/lateness -> fewer late drops, more state", "target": "trade-off",
         "actual": f"late {lo['late_ratio']} -> {hi['late_ratio']}, state {lo['peak_state_windows']} -> {hi['peak_state_windows']}",
         "met": hi["late_ratio"] < lo["late_ratio"] and hi["peak_state_windows"] >= lo["peak_state_windows"]},
        {"name": "shorter checkpoint interval replays fewer records", "target": "monotonic",
         "actual": str([c["replayed_records"] for c in ckpt]),
         "met": ckpt[0]["replayed_records"] <= ckpt[1]["replayed_records"] <= ckpt[2]["replayed_records"]},
    ]
    result = {"project": "11", "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "mode": "quick" if args.quick else "full", "python": platform.python_version(),
              "platform": platform.platform(), "params": {"events": n, "partitions": 4, "stalled_partition": 3},
              "headline": {"events_per_s": rows[0]["events_per_s"], "late_ratio_ooo30_disorder5": lo["late_ratio"],
                           "late_ratio_ooo30_disorder30": hi["late_ratio"]},
              "targets": targets, "rows": rows, "checkpoints": ckpt, "runtime_s": round(time.perf_counter() - t0, 2)}
    out = Path(__file__).parent / "results"
    out.mkdir(parents=True, exist_ok=True)
    (out / "latest.json").write_text(json.dumps(result, indent=1))
    for tg in targets:
        print(("MET  " if tg["met"] else "MISS ") + tg["name"] + " :: " + tg["actual"])


if __name__ == "__main__":
    main()
