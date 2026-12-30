"""D3: the lake's file format. No MinIO needed: Parquet is written to and read from memory."""
import io

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

import lake
from physics import BINS


def test_file_name_is_only_the_sequence_number():
    # The whole crash story depends on this: the retry after a crash must produce the SAME name.
    assert lake.key_for("dimuons", 42) == "dimuons/part-00000042.parquet"
    assert lake.key_for("dimuons", 42) == lake.key_for("dimuons", 42)


def test_parquet_round_trip_keeps_every_mass_in_its_bin():
    # Regression test for the bug found on the real lake: masses sitting exactly on bin edges
    # (the worst case) must land in the same bin after a write/read through Parquet.
    m = np.concatenate([BINS[1:-1], np.nextafter(BINS[1:-1], 0), np.nextafter(BINS[1:-1], 1)])
    rows = {c: np.zeros(len(m), dtype=lake.empty_rows()[c].dtype) for c in lake.COLUMNS}
    rows["mass"] = m
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pydict(rows, schema=lake.SCHEMA), buf)
    back = pq.read_table(io.BytesIO(buf.getvalue()), columns=["mass"]).column("mass").to_numpy()
    assert np.array_equal(np.histogram(back, BINS)[0], np.histogram(m, BINS)[0])


def test_float32_would_have_failed_that_test():
    # Proof the test above can fail: the old float32 schema moves edge values to the next bin.
    m = np.nextafter(BINS[1:-1], 0)                 # just below every edge
    assert not np.array_equal(np.histogram(m.astype(np.float32), BINS)[0], np.histogram(m, BINS)[0])


def test_concat_rows():
    a = {c: np.arange(2).astype(lake.empty_rows()[c].dtype) for c in lake.COLUMNS}
    assert len(lake.concat_rows([a, a])["mass"]) == 4
    assert len(lake.concat_rows([])["mass"]) == 0
