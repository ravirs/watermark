# Architecture — Stream Processing Engine

```
source (JSONL, per-partition offsets) ─► skip offsets < committed next_offset (replay) ─► parse/validate
   ├─ malformed ─► errors side output (counted)          ├─ control: idle | end
   └─ event ─► dedup (key,id within retention) ─► window assignment (aligned, half-open)
             ─► for each window: WM ≥ end + lateness ? late output : keyed state[count,sum] (+ preliminary row)
             ─► max_ts[p] ─► WM = max(WM, min_active(max_ts[p] − disorder)) ─► finalize ready windows
every N records / finish() ─► ONE SQLite transaction: outputs upsert (final never reopens), late, errors,
                              state snapshot, dedup, next offsets, {wm, max_ts, idle, ended}
```
* Event-vs-watermark order: an event is judged against the watermark *before* it advances it.
* Unseen active partitions block the global watermark; `idle` excludes a partition until it sends again; `end` on all
  partitions sets WM = +∞ (explicit EOF flush).
* Window id = `key|start|end`; late rows keyed by (partition, offset, window_start) → replay is idempotent.
* `oracle.py` recomputes the watermark from scratch for every arrival (O(n²)) as an independent reference.
