<!-- standalone:begin -->
# Watermark

**Event-time stream processor: windows, watermarks, lateness, exactly-once checkpoints.**

[![ci](https://github.com/ravirs/watermark/actions/workflows/ci.yml/badge.svg)](https://github.com/ravirs/watermark/actions/workflows/ci.yml) [![page](https://img.shields.io/badge/page-watermark-2a78d6)](https://ravirs.github.io/watermark/) [![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Real event streams arrive late, out of order and sometimes twice. This engine separates event time from processing time with per-partition watermarks, windowed aggregation, lateness routing and checkpoints that commit atomically with the output.

**Highlights**

- After a simulated crash at seven different points, restore-and-replay produced results identical to an uninterrupted run and to a deliberately naive O(n²) reference oracle.
- A silent partition blocks the global watermark until an idle marker excludes it - and a returning partition can never move the watermark backwards.
- Raising the disorder bound from 5 s to 30 s dropped late events from 4.7% to 0% while peak window state grew 329 → 554.

Project page: https://ravirs.github.io/watermark/ · by [Ravindra Sawant](https://www.linkedin.com/in/ravindra-sawant-7164193/) · [all my work](https://ravirs.github.io/)
<!-- standalone:end -->

## Overview
A stateful **event-time** streaming engine: tumbling and sliding half-open windows, per-partition and global
watermarks with a disorder bound, allowed lateness with an explicit late-event output, idle/end partition signals,
bounded event-id dedup, malformed-event side output, and **checkpoints that atomically commit offsets + watermark +
state + outputs** in one SQLite transaction so replay reproduces identical results. Built to a four-page product spec (requirements below).

## Quickstart
```bash
pip install -r requirements.txt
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

<!-- series:begin -->
## More systems I've built from scratch

| Area | Projects |
|---|---|
| Storage & data systems | [Strata](https://github.com/ravirs/strata) · [Tidelog](https://github.com/ravirs/tidelog) · [Floe](https://github.com/ravirs/floe) · [Flint](https://github.com/ravirs/flint) · [Warden](https://github.com/ravirs/warden) · [SnapshotDB](https://github.com/ravirs/snapshotdb) |
| AI infrastructure | [Nearline](https://github.com/ravirs/nearline) · [KVPager](https://github.com/ravirs/kvpager) · [Batchwise](https://github.com/ravirs/batchwise) · [Steadyhand](https://github.com/ravirs/steadyhand) · [Toolgate](https://github.com/ravirs/toolgate) |
| Distributed systems | [Quorum](https://github.com/ravirs/quorum) · [Tandem](https://github.com/ravirs/tandem) · [Burrow](https://github.com/ravirs/burrow) |

Everything else I build (iOS apps, ML/AI tools): **https://ravirs.github.io/**

*Built with [Claude Code](https://claude.com/claude-code) as an AI pair programmer from a written spec, then reviewed and verified with the acceptance tests and benchmarks above.*
<!-- series:end -->
