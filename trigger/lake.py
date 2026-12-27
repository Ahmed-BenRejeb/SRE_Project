"""Step 13: the "lake". Selected dimuon pairs go to object storage (MinIO, S3 API) as Parquet files.

    trigger RAM: pending rows ──(at a checkpoint, if big or old enough)──► PUT dimuons/part-00000042.parquet
                                                                           then checkpoint with seq = 43

Why Parquet: columnar. A query that needs only `mass` reads only the mass column's bytes, and each
column compresses well because its values look alike. ROOT files at CERN are columnar for the same reason.

Why the file name is ONLY the sequence number (no date, no timestamp, no random id): if the trigger
crashes after the PUT but before the checkpoint, it restarts from the old checkpoint (same seq) and
the next file it writes has the SAME name, so it overwrites the orphan instead of sitting next to
it as a duplicate. A name with the time in it would leave both files, and every row in both.
"""

import io
import os

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import fs

# One row per selected pair. partition+offset say exactly where in Kafka the event came from, so a
# file can be traced back to the log (and a reprocess can be checked against it).
SCHEMA = pa.schema([
    ("event_id", pa.int64()),
    ("partition", pa.int16()),
    ("offset", pa.int64()),
    # GeV. float64, NOT float32: it must be the exact value the trigger put in the histogram.
    # pair_mass() returns float64; storing a float32 copy moved values sitting near a bin edge into
    # the neighbouring bin (measured: 187 of 2,999 bins differed at 11.5M rows, totals equal).
    ("mass", pa.float64()),
    ("pt1", pa.float32()), ("eta1", pa.float32()), ("phi1", pa.float32()),
    ("pt2", pa.float32()), ("eta2", pa.float32()), ("phi2", pa.float32()),
])
COLUMNS = SCHEMA.names


def empty_rows() -> dict:
    return {f.name: np.empty(0, dtype=f.type.to_pandas_dtype()) for f in SCHEMA}


def concat_rows(chunks: list[dict]) -> dict:
    """Glue a list of {column: array} chunks into one {column: array}."""
    if not chunks:
        return empty_rows()
    return {c: np.concatenate([ch[c] for ch in chunks]) for c in COLUMNS}


def key_for(prefix: str, seq: int) -> str:
    return f"{prefix}/part-{seq:08d}.parquet"


class Lake:
    """A bucket + prefix on an S3-compatible store. Credentials come from the standard env vars
    AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY (in k8s: from the minio-creds Secret)."""

    def __init__(self, endpoint: str, bucket: str, prefix: str):
        scheme, _, host = endpoint.rpartition("://")
        self.s3 = fs.S3FileSystem(
            endpoint_override=host, scheme=scheme or "http", region="us-east-1",
            access_key=os.environ.get("AWS_ACCESS_KEY_ID"), secret_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
            allow_bucket_creation=True,
            # Fail fast instead of retrying for minutes: the trigger keeps the rows and tries again
            # at the next checkpoint, so a long hang here would only stall the histogram.
            connect_timeout=3, request_timeout=10,
            retry_strategy=fs.AwsStandardS3RetryStrategy(max_attempts=2),
        )
        self.bucket, self.prefix = bucket, prefix.strip("/")

    def ensure_bucket(self) -> None:
        if self.s3.get_file_info(self.bucket).type == fs.FileType.NotFound:
            self.s3.create_dir(self.bucket)    # on S3, a top-level "dir" is a bucket

    def path(self, seq: int) -> str:
        return f"{self.bucket}/{key_for(self.prefix, seq)}"

    def exists(self, seq: int) -> bool:
        return self.s3.get_file_info(self.path(seq)).type == fs.FileType.File

    def put(self, seq: int, rows: dict) -> int:
        """Write rows as one Parquet file at part-<seq>. Returns its size in bytes.
        The whole file is built in memory first, then sent: S3 makes an object visible only when
        its upload completes, so a reader sees the old object or the new one, never half of one
        (the same promise as our checkpoint's rename, from the store instead of the filesystem)."""
        table = pa.Table.from_pydict(rows, schema=SCHEMA)
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="zstd")
        data = buf.getvalue()
        with self.s3.open_output_stream(self.path(seq)) as out:
            out.write(data)
        return len(data)

    def list(self) -> list[fs.FileInfo]:
        sel = fs.FileSelector(f"{self.bucket}/{self.prefix}", allow_not_found=True)
        return sorted((i for i in self.s3.get_file_info(sel) if i.path.endswith(".parquet")),
                      key=lambda i: i.path)

    def read(self, path: str, columns=None) -> pa.Table:
        with self.s3.open_input_file(path) as f:
            return pq.read_table(f, columns=columns)
