"""Acceptance tests T01-T05 (PRD 11)."""
import pytest

from streamwin import Config, Engine, StreamError, generate, oracle, window_starts


def ev(p, off, i, ts, key="k", v=1):
    return {"partition": p, "offset": off, "id": i, "key": key, "ts": ts, "value": v}


def compare_with_oracle(trace, size, slide, disorder, late, parts, ckpt=7):
    e = Engine(Config(size, slide, disorder, late, parts, ckpt))
    e.run(trace)
    e.finish()
    exp, exp_late = oracle(trace, size, slide, disorder, late, parts)
    got = {(k, s, en): (c, t) for k, s, en, c, t, _ in e.outputs()}
    assert got == exp
    assert [x[:4] for x in e.late_events()] == exp_late
    return e


def test_t01_half_open_tumbling_and_overlapping_sliding_boundaries():
    assert window_starts(0, 60, 60) == [0] and window_starts(59, 60, 60) == [0] and window_starts(60, 60, 60) == [60]
    assert window_starts(60, 60, 15) == [15, 30, 45, 60]                   # every window with start <= ts < end
    trace = [ev(0, i, f"e{i}", ts) for i, ts in enumerate([0, 59, 60, 119, 120])]
    e = compare_with_oracle(trace, 60, 60, 0, 0, (0,))
    assert [(s, en, c) for _, s, en, c, _, _ in e.outputs()] == [(0, 60, 2), (60, 120, 2), (120, 180, 1)]
    e = compare_with_oracle(trace, 60, 15, 0, 0, (0,))
    assert sum(c for *_, c, _, _ in [(r[0], r[1], r[2], r[3], r[4], r[5]) for r in e.outputs()]) == 5 * 4


def test_t02_out_of_order_within_lateness_and_never_reopen():
    cfg = Config(size=60, disorder=10, allowed_lateness=20, partitions=(0,))
    e = Engine(cfg)
    e.run([ev(0, 0, "a", 10), ev(0, 1, "b", 75), ev(0, 2, "c", 55)])     # 55 is out of order but allowed
    assert e.m.late == 0 and e.windows[("k", 0)] == [2, 2]
    wm_before = e.watermark()
    e.process(ev(0, 3, "d", 200))                                         # finalizes [0,60)
    e.process(ev(0, 4, "e", 30))                                          # same window after finalization
    assert e.m.late == 1 and ("k", 0) not in e.windows                    # routed late, window not reopened
    e.process(ev(0, 5, "f", 1))
    assert e.watermark() >= wm_before and e.wm_history == sorted(e.wm_history)   # never decreases
    e.checkpoint()
    assert [r for r in e.outputs() if r[1] == 0] == [("k", 0, 60, 2, 2, 1)]


def test_t03_unseen_partition_stalls_idle_unblocks_returning_partition_and_eof():
    e = Engine(Config(size=10, disorder=0, partitions=(0, 1)))
    e.run([ev(0, i, f"a{i}", ts) for i, ts in enumerate([1, 15, 30])])
    assert e.watermark() == float("-inf") and len(e.windows) == 3        # unseen partition blocks progress
    e.process({"partition": 1, "offset": 0, "control": "idle"})
    assert e.watermark() == 30 and len(e.windows) == 1                    # idle marker lets WM advance
    e.process(ev(1, 1, "b1", 5))                                          # returning partition, old event
    assert e.watermark() == 30 and e.m.late == 1                          # WM did not move backward; late
    e.process(ev(1, 2, "b2", 40))
    assert e.watermark() == 30                                            # min(30, 40)
    e.process({"partition": 0, "offset": 3, "control": "end"})
    e.process({"partition": 1, "offset": 3, "control": "end"})
    assert e.watermark() == float("inf") and not e.windows                # EOF finalizes all, state -> 0
    trace = generate(400, partitions=3, keys=4, ooo=0.3, seed=9, stall=2)
    compare_with_oracle(trace, 20, 5, 4, 3, (0, 1, 2))                    # stalled partition fixture


@pytest.mark.parametrize("cut", [0, 1, 99, 100, 101, 250, 399])
def test_t04_crash_before_and_after_checkpoint_replays_to_identical_rows(tmp_path, cut):
    trace = generate(400, partitions=2, keys=6, ooo=0.25, seed=4)
    cfg = Config(size=30, slide=10, disorder=6, allowed_lateness=4, partitions=(0, 1), checkpoint_every=50)
    ref = Engine(cfg, tmp_path / "ref.db")
    ref.run(trace)
    ref.finish()
    crashed = Engine(cfg, tmp_path / "c.db")
    crashed.run(trace[:cut])                                              # cut%50==0 -> right after a checkpoint
    del crashed
    resumed = Engine(cfg, tmp_path / "c.db")
    resumed.run(trace)                                                    # replay from the start of the source
    resumed.finish()
    assert resumed.outputs() == ref.outputs() and resumed.late_events() == ref.late_events()
    ids = [r[0:3] for r in resumed.outputs(final_only=False)]
    assert len(ids) == len(set(ids))                                      # no duplicate deterministic window keys


def test_t05_dedup_retention_malformed_side_output_and_state_cap():
    e = Engine(Config(size=10, disorder=0, partitions=(0,), dedup_retention=100))
    e.run([ev(0, 0, "x", 5), ev(0, 1, "x", 6), ev(0, 2, "y", 7)])          # same id twice within retention
    assert e.m.duplicates == 1 and e.windows[("k", 0)] == [2, 2]
    e.run([{"partition": 0, "offset": 3, "id": "z", "key": "k", "ts": "soon", "value": 1},
           {"partition": 0, "offset": 4, "control": "bogus"}, {"partition": 7, "offset": 0, "id": "q"}])
    e.checkpoint()
    assert e.m.malformed == 3 and [r[:2] for r in e.errors()] == [(0, 3), (0, 4), (7, 0)]  # counted + side output
    capped = Engine(Config(size=10, disorder=1000, partitions=(0,), max_windows=5))
    with pytest.raises(StreamError):
        capped.run([ev(0, i, f"c{i}", i * 10, key=f"key{i}") for i in range(10)])   # fails visibly
    with pytest.raises(StreamError):
        Config(size=100, slide=0)
    with pytest.raises(StreamError):
        Config(size=1000, slide=1)                                         # excessive overlap
