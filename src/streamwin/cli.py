"""CLI: stream run --input trace.jsonl ... | stream gen | stream demo."""
from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path

from .engine import Config, Engine, StreamError, read_jsonl
from .gen import generate
from .oracle import oracle


def ev(p, off, i, key, ts, v=1):
    return {"partition": p, "offset": off, "id": i, "key": key, "ts": ts, "value": v}


def demo() -> int:
    cfg = Config(size=60, slide=60, disorder=10, allowed_lateness=20, partitions=(0, 1), checkpoint_every=1000)
    e = Engine(cfg)
    script = [ev(0, 0, "a", "u", 5), ev(0, 1, "b", "u", 59), ev(0, 2, "c", "u", 60), ev(0, 3, "d", "u", 50)]
    e.run(script)
    print(f"1) partition 0 sent ts 5, 59, 60 and out-of-order 50; partition 1 never seen -> WM = {e.watermark()} "
          f"(global watermark is blocked)")
    e.process({"partition": 1, "offset": 0, "control": "idle"})
    print(f"2) idle marker for partition 1 -> WM advances to {e.watermark()}")
    e.run([ev(0, 4, "e", "u", 95), ev(0, 5, "f", "u", 30)])
    print(f"3) ts 95 moves WM to {e.watermark()}; ts 30 arrives too late for [0,60)+20 lateness -> late output "
          f"{e.pending_late}")
    e.checkpoint()
    print(f"4) checkpoint #{e.m.checkpoints}: finalized {e.outputs()}")
    with tempfile.TemporaryDirectory() as d:
        trace = generate(600, partitions=2, keys=5, ooo=0.2, seed=3)
        cfg2 = Config(size=30, slide=10, disorder=5, allowed_lateness=5, partitions=(0, 1), checkpoint_every=50)
        ref = Engine(cfg2, f"{d}/ref.db")
        ref.run(trace)
        ref.finish()
        crashed = Engine(cfg2, f"{d}/crash.db")
        crashed.run(trace[:347])                         # ~7 checkpoints, then the process dies mid-interval
        del crashed
        resumed = Engine(cfg2, f"{d}/crash.db")          # restore committed offsets/state, replay the source
        resumed.run(trace)
        resumed.finish()
        exp, exp_late = oracle(trace, 30, 10, 5, 5, (0, 1))
        got = {(k, s, e_): (c, t) for k, s, e_, c, t, _ in resumed.outputs()}
        print(f"5) sliding 30/10 trace of 600 events: killed after event 347, restored and replayed "
              f"(skipped {resumed.m.replay_skipped} already-committed records)")
        print(f"   restored output == uninterrupted run: {resumed.outputs() == ref.outputs()}; "
              f"== naive oracle: {got == exp}; late events match oracle: "
              f"{[x[:4] for x in resumed.late_events()] == exp_late}; state left at EOF: {len(resumed.windows)}")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="stream")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--input", required=True)
    r.add_argument("--window", type=int, default=60)
    r.add_argument("--slide", type=int)
    r.add_argument("--disorder", type=int, default=10)
    r.add_argument("--allowed-late", type=int, default=0)
    r.add_argument("--partitions", default="0,1,2,3")
    r.add_argument("--checkpoint-every", type=int, default=1000)
    r.add_argument("--db", default="stream.db")
    g = sub.add_parser("gen")
    g.add_argument("--events", type=int, default=1000)
    g.add_argument("--partitions", type=int, default=4)
    g.add_argument("--keys", type=int, default=10)
    g.add_argument("--ooo", type=float, default=0.1)
    g.add_argument("--seed", type=int, default=1)
    g.add_argument("--out", required=True)
    sub.add_parser("demo")
    args = ap.parse_args(argv)
    try:
        if args.cmd == "demo":
            return demo()
        if args.cmd == "gen":
            recs = generate(args.events, args.partitions, args.keys, args.ooo, seed=args.seed)
            Path(args.out).write_text("".join(json.dumps(x) + "\n" for x in recs))
            print(f"wrote {len(recs)} records to {args.out}")
            return 0
        cfg = Config(args.window, args.slide, args.disorder, args.allowed_late,
                     tuple(int(p) for p in args.partitions.split(",")), args.checkpoint_every)
        e = Engine(cfg, args.db)
        e.run(read_jsonl(args.input))
        if set(cfg.partitions) <= e.ended:
            e.finish()
        else:
            e.checkpoint()
        print(json.dumps({"events": e.m.events, "finalized_windows": len(e.outputs()), "late": e.m.late,
                          "malformed": e.m.malformed, "watermark": e.watermark(), "open_windows": len(e.windows),
                          "replay_skipped": e.m.replay_skipped, "db": args.db}))
        return 0
    except StreamError as exc:
        print(f"error: {exc}")
        return 2
