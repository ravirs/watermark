"""Event-time windowed aggregation with per-partition watermarks, lateness routing and transactional checkpoints.

Watermark: per partition p, candidate = max_ts[p] - disorder. Global WM = max(previous, min(candidate over configured
partitions that are neither idle nor ended)); an active partition that has never been seen blocks progress.
Each event is evaluated against the watermark *before* it advances the watermark. Windows are half-open
[start, start + size), aligned to multiples of `slide`; a window is final once WM >= end + allowed_lateness.
Checkpoint = ONE SQLite transaction holding source offsets, watermark state, live window state, finalized outputs,
late events and dedup state, so replay from committed offsets reproduces identical final rows.
"""
from __future__ import annotations

import json
import sqlite3
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Iterable, Iterator

NEG_INF = float("-inf")


class StreamError(Exception):
    pass


@dataclass(frozen=True)
class Event:
    partition: int
    offset: int
    id: str
    key: str
    ts: int
    value: int


@dataclass
class Config:
    size: int = 60
    slide: int | None = None           # None => tumbling
    disorder: int = 10
    allowed_lateness: int = 0
    partitions: tuple = (0,)
    checkpoint_every: int = 1000
    emit_preliminary: bool = False
    dedup_retention: int | None = None  # seconds of event time; None disables dedup
    max_windows: int = 1_000_000

    def __post_init__(self) -> None:
        self.slide = self.size if self.slide is None else self.slide
        if self.size <= 0 or self.slide <= 0 or self.slide > self.size:
            raise StreamError("need 0 < slide <= size")
        if self.size // self.slide > 100:
            raise StreamError("excessive window overlap (size/slide > 100)")
        if self.disorder < 0 or self.allowed_lateness < 0 or not self.partitions:
            raise StreamError("disorder/lateness must be >= 0 and partitions non-empty")


def window_starts(ts: int, size: int, slide: int) -> list[int]:
    """Aligned starts s (multiples of slide, floor division) with s <= ts < s + size."""
    first = (ts // slide) * slide
    return [s for s in range(first, ts - size, -slide)][::-1]


def parse(rec: dict) -> Event:
    try:
        ev = Event(int(rec["partition"]), int(rec["offset"]), str(rec["id"]), str(rec["key"]), int(rec["ts"]),
                   int(rec["value"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise StreamError(f"malformed event: {exc}") from None
    if isinstance(rec["ts"], bool) or isinstance(rec["value"], bool) or ev.ts < 0 or len(ev.key) > 256:
        raise StreamError("malformed event: bad ts/value/key")
    return ev


@dataclass
class Metrics:
    events: int = 0
    late: int = 0
    duplicates: int = 0
    malformed: int = 0
    finalized: int = 0
    checkpoints: int = 0
    checkpoint_s: float = 0.0
    replay_skipped: int = 0
    max_state: int = 0
    proc_times: list = field(default_factory=list)


class Engine:
    def __init__(self, cfg: Config, db_path: str | Path = ":memory:", restore: bool = True) -> None:
        self.cfg = cfg
        self.db = sqlite3.connect(str(db_path), isolation_level=None)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS outputs (window_id TEXT PRIMARY KEY, key TEXT, start INT, end_ INT, count INT,
              sum INT, final INT);
            CREATE TABLE IF NOT EXISTS late (partition INT, offset INT, event_id TEXT, window_start INT, reason TEXT,
              PRIMARY KEY (partition, offset, window_start));
            CREATE TABLE IF NOT EXISTS errors (partition INT, offset INT, reason TEXT, PRIMARY KEY (partition, offset));
            CREATE TABLE IF NOT EXISTS state (key TEXT, start INT, count INT, sum INT, PRIMARY KEY (key, start));
            CREATE TABLE IF NOT EXISTS offsets (partition INT PRIMARY KEY, next_offset INT);
            CREATE TABLE IF NOT EXISTS dedup (key TEXT, id TEXT, ts INT, PRIMARY KEY (key, id));
            CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
        """)
        self.windows: dict[tuple[str, int], list[int]] = {}
        self.max_ts: dict[int, int] = {}
        self.idle: set[int] = set()
        self.ended: set[int] = set()
        self.wm: float = NEG_INF
        self.next_offset: dict[int, int] = {p: 0 for p in cfg.partitions}
        self.seen: dict[tuple[str, str], int] = {}
        self.pending_out: dict[str, tuple] = {}
        self.pending_late: list[tuple] = []
        self.pending_err: list[tuple] = []
        self.wm_history: list[float] = []
        self.m = Metrics()
        self._since_ckpt = 0
        if restore:
            self.restore()

    # ------------------------------------------------------------------ input
    def run(self, records: Iterable[dict]) -> None:
        for rec in records:
            self.process(rec)

    def process(self, rec: dict) -> None:
        t0 = time.perf_counter()
        p = rec.get("partition")
        if p not in self.next_offset:
            self._error(rec, "unknown partition")
            return
        off = rec.get("offset")
        if not isinstance(off, int) or off < self.next_offset[p]:
            if isinstance(off, int):
                self.m.replay_skipped += 1  # already reflected in the restored checkpoint
                return
            self._error(rec, "missing offset")
            return
        self.next_offset[p] = off + 1
        ctl = rec.get("control")
        if ctl == "idle":
            self.mark_idle(p)
        elif ctl == "end":
            self.ended.add(p)
            self._advance()
        elif ctl is not None:
            self._error(rec, f"unknown control {ctl!r}")
        else:
            try:
                ev = parse(rec)
            except StreamError as exc:
                self._error(rec, str(exc))
                return
            self._event(ev)
        self._since_ckpt += 1
        if self._since_ckpt >= self.cfg.checkpoint_every:
            self.checkpoint()
        self.m.proc_times.append(time.perf_counter() - t0)

    def _error(self, rec: dict, reason: str) -> None:
        self.m.malformed += 1  # counted + side output, never silently dropped
        p, off = rec.get("partition"), rec.get("offset")
        if isinstance(p, int) and isinstance(off, int):
            self.pending_err.append((p, off, reason[:200]))
            if p in self.next_offset and off >= self.next_offset[p]:
                self.next_offset[p] = off + 1

    def _event(self, ev: Event) -> None:
        self.m.events += 1
        if self.cfg.dedup_retention is not None:
            k = (ev.key, ev.id)
            if k in self.seen:
                self.m.duplicates += 1
                return
            self.seen[k] = ev.ts
        for start in window_starts(ev.ts, self.cfg.size, self.cfg.slide):
            end = start + self.cfg.size
            if self.wm >= end + self.cfg.allowed_lateness:  # judged against the watermark before this event
                self.m.late += 1
                self.pending_late.append((ev.partition, ev.offset, ev.id, start, "beyond allowed lateness"))
                continue
            w = self.windows.get((ev.key, start))
            if w is None:
                if len(self.windows) >= self.cfg.max_windows:
                    raise StreamError(f"state cap of {self.cfg.max_windows} windows exceeded")
                w = self.windows[(ev.key, start)] = [0, 0]
            w[0] += 1
            w[1] += ev.value
            if self.cfg.emit_preliminary:
                self.pending_out[f"{ev.key}|{start}|{end}"] = (ev.key, start, end, w[0], w[1], 0)
        self.m.max_state = max(self.m.max_state, len(self.windows))
        self.max_ts[ev.partition] = max(self.max_ts.get(ev.partition, ev.ts), ev.ts)
        self.idle.discard(ev.partition)  # a returning partition cannot move the WM backward (max below)
        self._advance()

    def mark_idle(self, p: int) -> None:
        self.idle.add(p)
        self._advance()

    # ------------------------------------------------------------------ watermark + finalization
    def watermark(self) -> float:
        return self.wm

    def _advance(self) -> None:
        active = [p for p in self.cfg.partitions if p not in self.idle and p not in self.ended]
        if not active:
            cand = float("inf") if set(self.cfg.partitions) <= self.ended else NEG_INF
        elif any(p not in self.max_ts for p in active):
            cand = NEG_INF                     # an active partition we've never seen blocks progress
        else:
            cand = min(self.max_ts[p] - self.cfg.disorder for p in active)
        new = max(self.wm, cand)
        if new < self.wm:
            raise StreamError("watermark regressed")  # unreachable by construction; guards refactors
        self.wm = new
        self.wm_history.append(new)
        ready = sorted((s + self.cfg.size, k, s) for (k, s) in self.windows
                       if self.wm >= s + self.cfg.size + self.cfg.allowed_lateness)
        for end, key, start in ready:
            count, total = self.windows.pop((key, start))
            self.pending_out[f"{key}|{start}|{end}"] = (key, start, end, count, total, 1)
            self.m.finalized += 1
        if self.cfg.dedup_retention is not None and self.wm != NEG_INF:
            horizon = self.wm - max(self.cfg.dedup_retention, self.cfg.size + self.cfg.allowed_lateness)
            self.seen = {k: ts for k, ts in self.seen.items() if ts >= horizon}

    def finish(self) -> None:
        """Explicit EOF: only valid when all sources ended; flushes every window and checkpoints."""
        self.ended = set(self.cfg.partitions)
        self._advance()
        self.checkpoint()

    # ------------------------------------------------------------------ checkpoint / restore
    def checkpoint(self) -> None:
        t0 = time.perf_counter()
        c = self.db
        c.execute("BEGIN IMMEDIATE")
        try:
            for wid, (k, s, e, n, total, final) in self.pending_out.items():
                cur = c.execute("SELECT final, count, sum FROM outputs WHERE window_id=?", (wid,)).fetchone()
                if cur and cur[0] == 1:
                    if final == 1 and (cur[1], cur[2]) != (n, total):
                        raise StreamError(f"finalized window {wid} would reopen with different values")
                    continue  # finalized windows never reopen
                c.execute("INSERT INTO outputs VALUES (?,?,?,?,?,?,?) ON CONFLICT(window_id) DO UPDATE SET "
                          "count=excluded.count, sum=excluded.sum, final=excluded.final", (wid, k, s, e, n, total, final))
            c.executemany("INSERT OR IGNORE INTO late VALUES (?,?,?,?,?)", self.pending_late)
            c.executemany("INSERT OR IGNORE INTO errors VALUES (?,?,?)", self.pending_err)
            c.execute("DELETE FROM state")
            c.executemany("INSERT INTO state VALUES (?,?,?,?)", [(k, s, w[0], w[1]) for (k, s), w in self.windows.items()])
            c.execute("DELETE FROM dedup")
            c.executemany("INSERT INTO dedup VALUES (?,?,?)", [(k, i, ts) for (k, i), ts in self.seen.items()])
            c.executemany("INSERT OR REPLACE INTO offsets VALUES (?,?)", list(self.next_offset.items()))
            meta = {"wm": None if self.wm == NEG_INF else self.wm, "max_ts": self.max_ts, "idle": sorted(self.idle),
                    "ended": sorted(self.ended), "config": asdict(self.cfg), "checkpoint": self.m.checkpoints + 1}
            c.execute("INSERT OR REPLACE INTO meta VALUES ('state', ?)", (json.dumps(meta, default=str),))
            c.execute("COMMIT")
        except BaseException:
            c.execute("ROLLBACK")
            raise
        self.pending_out, self.pending_late, self.pending_err = {}, [], []
        self._since_ckpt = 0
        self.m.checkpoints += 1
        self.m.checkpoint_s += time.perf_counter() - t0

    def restore(self) -> bool:
        row = self.db.execute("SELECT v FROM meta WHERE k='state'").fetchone()
        if row is None:
            return False
        meta = json.loads(row[0])
        self.wm = NEG_INF if meta["wm"] is None else float(meta["wm"])
        self.max_ts = {int(p): int(t) for p, t in meta["max_ts"].items()}
        self.idle, self.ended = set(meta["idle"]), set(meta["ended"])
        self.windows = {(k, s): [n, t] for k, s, n, t in self.db.execute("SELECT key, start, count, sum FROM state")}
        self.next_offset.update({p: o for p, o in self.db.execute("SELECT partition, next_offset FROM offsets")})
        self.seen = {(k, i): ts for k, i, ts in self.db.execute("SELECT key, id, ts FROM dedup")}
        return True

    # ------------------------------------------------------------------ results
    def outputs(self, final_only: bool = True) -> list[tuple]:
        q = "SELECT key, start, end_, count, sum, final FROM outputs" + (" WHERE final=1" if final_only else "")
        return sorted(self.db.execute(q).fetchall())

    def late_events(self) -> list[tuple]:
        return sorted(self.db.execute("SELECT partition, offset, event_id, window_start FROM late").fetchall())

    def errors(self) -> list[tuple]:
        return sorted(self.db.execute("SELECT partition, offset, reason FROM errors").fetchall())


def read_jsonl(path: str | Path) -> Iterator[dict]:
    with open(path) as fh:
        for i, line in enumerate(fh):
            if line.strip():
                try:
                    yield json.loads(line)
                except ValueError:
                    yield {"partition": None, "offset": None, "_raw_line": i}
