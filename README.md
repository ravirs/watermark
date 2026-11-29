# 11 · Stream Processing Engine

A stateful **event-time** streaming engine: tumbling and sliding half-open windows, per-partition and global
watermarks with a disorder bound, allowed lateness with an explicit late-event output, idle/end partition signals,
bounded event-id dedup, malformed-event side output, and **checkpoints that atomically commit offsets + watermark +
state + outputs** in one SQLite transaction so replay reproduces identical results. PRD:
`claudeprojects/11_stream_processing_engine.pdf`.

## Quickstart
```bash
cd projects/11-stream-processing
PYTHONPATH=src python -m streamwin demo
PYTHONPATH=src python -m streamwin gen --events 5000 --partitions 4 --ooo 0.2 --out /tmp/trace.jsonl
PYTHONPATH=src python -m streamwin run --input /tmp/trace.jsonl --window 60 --slide 15 --disorder 10 --allowed-late 20 --db /tmp/out.db
python -m pytest -q && python benchmarks/bench.py --quick
```

## Requirement status
| Req | Pri | Status | Evidence |
|---|---|---|---|
| FR-01 ingest, validate, offsets | P0 | ✅ pass | T01, T05 |
| FR-02 tumbling/sliding, monotonic watermarks | P0 | ✅ pass | T01–T03 + oracle parity |
| FR-03 finalization, late output, preliminary rows | P0 | ✅ pass | T02, T03 |
| FR-04 atomic checkpoint, restore, replay | P0 | ✅ pass | T04 (7 crash points) |
| FR-05 dedup, idle/end, metrics, side output | P1 | ✅ pass | T05, T03 |

## Benchmark
`benchmarks/bench.py`: 4 partitions (one stalled + idle marker), 1K/10K keys, 0/10/30% out-of-order, tumbling vs
sliding, disorder/lateness 5/0 vs 30/30, checkpoint every 100/1K/10K with a crash at 60% and restore. Reports
events/s, p95 µs, peak state, late ratio, watermark lag, checkpoint ms, replay length and parity.

## Limitations
Single operator, finite replayable file source; no distributed barriers, joins, session windows or external
exactly-once. See [docs/architecture.md](docs/architecture.md).
