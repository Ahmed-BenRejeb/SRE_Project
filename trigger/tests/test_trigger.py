"""D3: the trigger's guarantees. Dedupe by event_id, offsets that move with the data, bad messages
skipped (not fatal), and a checkpoint that brings back exactly the same state."""
import json

import numpy as np

import trigger
from conftest import FakeMsg, event

N = 1000   # a small id space: the real one is 61.5M (one byte each), not needed to test the logic


def test_parse_selects_only_opposite_charge_pairs():
    assert trigger.parse(event(1))[1] is not None
    same = [dict(pt=10, eta=0, phi=0, charge=1), dict(pt=10, eta=0, phi=1, charge=1)]
    assert trigger.parse(event(2, same))[1] is None
    assert trigger.parse(event(3, same[:1]))[1] is None         # one muon: no pair


def test_duplicates_are_counted_once():
    s = trigger.State(N)
    trigger.apply_batch(s, [FakeMsg(0, 0, event(7)), FakeMsg(1, 0, event(7))])   # a replay / retry
    assert s.c["events"] == 1 and s.c["duplicates"] == 1
    assert s.c["selected"] == 1 and s.counts.sum() == 1          # one entry in the histogram, not two


def test_offsets_are_next_to_read_per_partition():
    s = trigger.State(N)
    trigger.apply_batch(s, [FakeMsg(0, 5, event(1)), FakeMsg(2, 9, event(2)), FakeMsg(0, 6, event(3))])
    assert s.offsets == {0: 7, 2: 10}            # the NEXT offset, so a restart doesn't re-read the last one


def test_bad_messages_are_skipped_but_still_move_the_offset():
    s = trigger.State(N)
    trigger.apply_batch(s, [FakeMsg(0, 0, b"not json"), FakeMsg(0, 1, event(1, v=2)), FakeMsg(0, 2, event(5000))])
    assert s.c["bad"] == 2 and s.c["out_of_range"] == 1 and s.c["events"] == 0
    assert s.offsets == {0: 3}                   # else one poison message would be re-read forever (T03)


def test_lake_rows_carry_where_they_came_from():
    s = trigger.State(N)
    trigger.apply_batch(s, [FakeMsg(1, 41, event(9))], collect=True)
    (rows,) = s.pending
    assert rows["event_id"].tolist() == [9] and rows["partition"].tolist() == [1] and rows["offset"].tolist() == [41]
    assert rows["mass"].dtype == np.float64      # the float32 bug: the stored mass IS the counted mass


def test_checkpoint_round_trip(tmp_path):
    s = trigger.State(N)
    trigger.apply_batch(s, [FakeMsg(0, i, event(i)) for i in range(50)], collect=True)
    s.lake.update(seq=3, files=3, rows=120, bytes=999)
    path = tmp_path / "ck.npz"
    s.save(path, "raw-events")
    r = trigger.State.load(path, "raw-events", N)
    assert np.array_equal(r.counts, s.counts) and np.array_equal(r.seen, s.seen)
    assert r.offsets == s.offsets and r.c == s.c and r.lake == s.lake
    assert r.pending_rows == s.pending_rows == 50
    assert np.array_equal(r.pending[0]["event_id"], np.arange(50))
    assert not path.with_suffix(".tmp").exists()  # the temp file was renamed, not left behind


def test_checkpoint_from_another_topic_is_refused(tmp_path):
    path = tmp_path / "ck.npz"
    trigger.State(N).save(path, "raw-events")
    try:
        trigger.State.load(path, "other-topic", N)
    except SystemExit as e:
        assert "other-topic" in str(e)
    else:
        raise AssertionError("loaded a checkpoint that belongs to another topic")


def test_old_checkpoint_without_lake_counts_everything_as_missing(tmp_path):
    # A checkpoint from before step 13: its pairs are in the histogram but in no Parquet file.
    s = trigger.State(N)
    trigger.apply_batch(s, [FakeMsg(0, i, event(i)) for i in range(10)])
    path = tmp_path / "ck.npz"
    with open(path, "wb") as f:   # write it the pre-step-13 way: no "lake", no pending columns
        np.savez(f, counts=s.counts, seen=np.packbits(s.seen), n_ids=N, parts=np.array([0]),
                 offs=np.array([10]), counters=json.dumps(s.c), topic="raw-events")
    r = trigger.State.load(path, "raw-events", N)
    assert r.lake["missing"] == 10 and r.pending_rows == 0
