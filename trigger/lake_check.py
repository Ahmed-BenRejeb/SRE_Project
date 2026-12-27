"""Step 13 proof: is what's in MinIO the same as what the trigger counted?

Reads every Parquet file in the bucket (only the event_id and mass columns: that's what columnar
buys you) and checks, against the trigger's live /lake and /histogram:

  1. part numbers are 0..next_part-1 with no gap   (a gap = a file the checkpoint thinks exists, but doesn't)
  2. no event_id appears twice across files         (an orphan that was NOT overwritten would show here)
  3. rows in files == rows the checkpoint recorded  (pending rows are not in a file yet, by design)
  4. histogram(masses in files) + histogram(pending rows) == live histogram, in every one of the
     2,999 bins (pairs outside 0.25-300 GeV are in the files but in no bin: why we compare bins)

Usage:  uv run lake_check.py [--trigger http://localhost:8092] [--s3-endpoint http://localhost:9000]
Credentials: AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY (the justfile sets the lab's).
"""

import argparse
import json
import os
import re
import sys
import time
import urllib.request

import numpy as np

import lake as lakelib
from physics import BINS


def get(url: str):
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.load(r)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--trigger", default="http://localhost:8092")
    ap.add_argument("--s3-endpoint", default=os.environ.get("S3_ENDPOINT", "http://localhost:9000"))
    ap.add_argument("--s3-bucket", default="tier0")
    ap.add_argument("--s3-prefix", default="dimuons")
    args = ap.parse_args()

    # The trigger first, the bucket second: a file written in between has part >= next_part and is
    # set aside below. /lake?hist=1 gives counters and histogram from the same instant (one lock).
    st = get(f"{args.trigger}/lake?hist=1")
    hist = np.array(st["counts"], dtype=np.int64)
    if not st["enabled"]:
        print("the trigger runs without --s3-endpoint: no lake to check")
        return 1
    lake = lakelib.Lake(args.s3_endpoint, args.s3_bucket, args.s3_prefix)
    t = time.perf_counter()
    infos = lake.list()
    seqs = [int(re.search(r"part-(\d+)\.parquet$", i.path).group(1)) for i in infos]
    committed = [(s, i) for s, i in zip(seqs, infos) if s < st["next_part"]]
    orphans = [s for s in seqs if s >= st["next_part"]]   # written, but its checkpoint never happened (yet)

    ids, masses = [], []
    for _, info in committed:
        tb = lake.read(info.path, columns=["event_id", "mass"])
        ids.append(tb.column("event_id").to_numpy())
        masses.append(tb.column("mass").to_numpy())
    ids = np.concatenate(ids) if ids else np.empty(0, np.int64)
    masses = np.concatenate(masses) if masses else np.empty(0, np.float32)
    nbytes = sum(i.size for _, i in committed)
    dt = time.perf_counter() - t

    print(f"bucket s3://{args.s3_bucket}/{args.s3_prefix}/: {len(committed)} files, {len(ids):,} rows, "
          f"{nbytes / 1e6:.1f} MB (read 2 of {len(lakelib.COLUMNS)} columns in {dt:.1f} s)")
    print(f"trigger: next_part={st['next_part']} rows={st['rows']:,} pending={st['pending']:,} "
          f"missing={st['missing']:,} (pairs counted before the lake existed)")
    if orphans:
        print(f"note: parts {orphans} are past the checkpoint: orphans from a crash, the next write overwrites them")

    ok = True
    def check(name, good, detail=""):
        nonlocal ok
        ok &= bool(good)
        print(f"  [{'ok' if good else 'FAIL'}] {name}{'  ' + detail if detail else ''}")

    have = {s for s, _ in committed}
    gaps = sorted(set(range(st["next_part"])) - have)
    check("parts 0..next_part-1, no gap", not gaps, f"missing parts: {gaps[:10]}" if gaps else "")
    n_unique = len(np.unique(ids))
    check("no event_id in two files", n_unique == len(ids), f"{len(ids) - n_unique:,} duplicated rows")
    check("rows in files == rows in checkpoint", len(ids) == st["rows"], f"{len(ids):,} vs {st['rows']:,}")
    # Rows outside 0.25-300 GeV are in the files (every pair is) but not in any histogram bin, so
    # compare histograms, not row counts. pending_counts = the histogram of the rows still in RAM.
    diff = hist - np.histogram(masses, bins=BINS)[0] - np.array(st["pending_counts"], dtype=np.int64)
    if st["missing"] == 0:
        check("histogram(files) + histogram(pending) == live histogram, every bin", not diff.any(),
              f"{int((diff != 0).sum())} bins differ, total {int(diff.sum()):+,}")
    else:   # pairs from before the lake are in the live histogram only: we can just check no bin is short
        check("histogram(files) + histogram(pending) <= live histogram, every bin", (diff >= 0).all(),
              f"{int(diff.sum()):,} pairs in the histogram from before the lake, {int((diff < 0).sum())} bins short")
    print("MATCH" if ok else "MISMATCH")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
