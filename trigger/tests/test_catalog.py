"""D3: the catalog's UPSERT against a REAL Postgres (an UPSERT is a database feature, not Python
logic: mocking it would test nothing). Runs only when TEST_PG_DSN is set: in CI (a Postgres service
container) or locally with  `just test-pg`. Each test uses its own table, dropped afterwards."""
import os
import uuid

import numpy as np
import pytest

import catalog
import lake

DSN = os.environ.get("TEST_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="set TEST_PG_DSN to run the catalog tests against Postgres")


@pytest.fixture
def cat():
    c = catalog.Catalog(DSN, f"lake_files_test_{uuid.uuid4().hex[:8]}")
    yield c
    import psycopg
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(c._sql("DROP TABLE IF EXISTS {table}"))


def rows(n, part=0, first_offset=0):
    r = {k: np.zeros(n, dtype=v.dtype) for k, v in lake.empty_rows().items()}
    r["event_id"] = np.arange(n); r["partition"][:] = part; r["offset"] = np.arange(first_offset, first_offset + n)
    r["mass"] = np.linspace(1, 100, n)
    return r


def test_rewrite_after_a_crash_replaces_the_row_and_counts_it(cat):
    assert cat.upsert(catalog.describe(0, "dimuons/part-00000000.parquet", rows(10), 500)) == 1
    # the restart writes part-0 again, with different content: same key, so it REPLACES the row
    assert cat.upsert(catalog.describe(0, "dimuons/part-00000000.parquet", rows(6), 300)) == 2
    (f,) = cat.files()
    assert (f["seq"], f["rows"], f["bytes"], f["writes"]) == (0, 6, 300, 2)


def test_offsets_per_partition_are_recorded(cat):
    d = catalog.describe(5, "k", rows(4, part=2, first_offset=100), 1)
    assert d["offsets"] == '{"2": [100, 103]}' and d["min_event_id"] == 0 and d["max_event_id"] == 3


def test_files_below_hides_rows_ahead_of_the_checkpoint(cat):
    for seq in range(3):
        cat.upsert(catalog.describe(seq, f"k{seq}", rows(1), 1))
    assert [f["seq"] for f in cat.files(below=2)] == [0, 1]
