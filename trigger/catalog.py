"""Step 14: the catalog. One row per Parquet file, in Postgres (CloudNativePG in k8s).

The catalog is the COMMIT POINT of the lake: a file counts only once its row is here.

    flush:  ① PUT part-N.parquet to MinIO   ② UPSERT row N here   ③ checkpoint (seq = N+1)

    crash after ①:  file without a row = an orphan. Readers ignore it (they read the catalog,
                    not the bucket listing); the restarted trigger overwrites it.
    crash after ②:  file + row, checkpoint still says N. The restart writes file N again and
                    UPSERTs row N again (writes = 2). Same name, same row key: still no duplicate.

Why not "list the bucket" to find the files? A listing can't tell an orphan from a real file, and
on real S3 at scale, listing millions of objects is slow and costs money per request. Iceberg,
Delta Lake and Hive Metastore all keep the file list in a catalog for these reasons.

One connection per flush (every ~30-60 s), not a long-lived one: after a CNPG failover the
catalog-rw Service points at the new primary, and a fresh connection simply goes there.
"""

import json

import numpy as np
import psycopg
from psycopg import sql

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS {table} (
    seq          integer     PRIMARY KEY,          -- part number = the file's identity
    key          text        NOT NULL UNIQUE,      -- dimuons/part-00000042.parquet
    rows         integer     NOT NULL,
    bytes        bigint      NOT NULL,
    min_event_id bigint      NOT NULL,
    max_event_id bigint      NOT NULL,
    min_mass     real        NOT NULL,             -- lets a query skip files: "mass 80-100 GeV?"
    max_mass     real        NOT NULL,
    offsets      jsonb       NOT NULL,             -- {{"0": [first, last], ...}}: where in Kafka it came from ({{ }} = a literal brace in sql.SQL)
    written_at   timestamptz NOT NULL DEFAULT now(),
    writes       integer     NOT NULL DEFAULT 1    -- > 1: rewritten after a crash before its checkpoint
);
"""

UPSERT_SQL = """
INSERT INTO {table} (seq, key, rows, bytes, min_event_id, max_event_id, min_mass, max_mass, offsets)
VALUES (%(seq)s, %(key)s, %(rows)s, %(bytes)s, %(min_event_id)s, %(max_event_id)s, %(min_mass)s, %(max_mass)s, %(offsets)s)
ON CONFLICT (seq) DO UPDATE SET
    key = EXCLUDED.key, rows = EXCLUDED.rows, bytes = EXCLUDED.bytes,
    min_event_id = EXCLUDED.min_event_id, max_event_id = EXCLUDED.max_event_id,
    min_mass = EXCLUDED.min_mass, max_mass = EXCLUDED.max_mass, offsets = EXCLUDED.offsets,
    written_at = now(), writes = {table}.writes + 1
RETURNING writes
"""


def describe(seq: int, key: str, rows: dict, nbytes: int) -> dict:
    """The catalog row for one file, computed from the rows we just wrote."""
    offsets = {}
    for p in np.unique(rows["partition"]):
        o = rows["offset"][rows["partition"] == p]
        offsets[str(int(p))] = [int(o.min()), int(o.max())]
    return dict(seq=seq, key=key, rows=len(rows["mass"]), bytes=nbytes,
                min_event_id=int(rows["event_id"].min()), max_event_id=int(rows["event_id"].max()),
                min_mass=float(rows["mass"].min()), max_mass=float(rows["mass"].max()),
                offsets=json.dumps(offsets))


class Catalog:
    """table: lake_files for the real pipeline; step 16's dev copy (Tilt) uses lake_files_dev, so
    the two can share one Postgres without ever touching each other's rows."""

    def __init__(self, dsn: str, table: str = "lake_files"):
        self.dsn, self.table = dsn, table
        self.ready = False

    def _sql(self, template: str) -> sql.Composed:
        # sql.Identifier quotes the name safely: a table name can't be a query parameter (%s)
        return sql.SQL(template).format(table=sql.Identifier(self.table))

    def _connect(self):
        # connect_timeout: fail fast (the trigger keeps the rows and retries at the next checkpoint)
        return psycopg.connect(self.dsn, connect_timeout=3, autocommit=False)

    def upsert(self, row: dict) -> int:
        """Commit one file. Returns how many times this seq has been written (1 = first time).
        The transaction COMMIT is the moment the file starts to exist for readers."""
        with self._connect() as conn:            # `with`: commit on success, rollback on error, then close
            if not self.ready:
                conn.execute(self._sql(SCHEMA_SQL))
                self.ready = True
            return conn.execute(self._sql(UPSERT_SQL), row).fetchone()[0]

    def files(self, below: int | None = None) -> list[dict]:
        """All committed files (optionally only seq < below), in order."""
        with self._connect() as conn:
            conn.execute(self._sql(SCHEMA_SQL))
            cur = conn.execute(self._sql("SELECT seq, key, rows, bytes, writes FROM {table} "
                                         + ("WHERE seq < %s " if below is not None else "") + "ORDER BY seq"),
                               (below,) if below is not None else ())
            cols = [d.name for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]
