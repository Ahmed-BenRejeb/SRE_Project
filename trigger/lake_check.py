"""Step 13 proof: is what's in MinIO the same as what the trigger counted?

Reads every Parquet file in the bucket (only the event_id and mass columns: that's what columnar
buys you) and checks, against the trigger's live /lake and /histogram:

  1. part numbers are 0..next_part-1 with no gap   (a gap = a file the checkpoint thinks exists, but doesn't)
  2. no event_id appears twice across files         (an orphan that was NOT overwritten would show here)
  3. rows in files == rows the checkpoint recorded  (pending rows are not in a file yet, by design)
  4. histogram(masses in files) + histogram(pending rows) == live histogram, in every one of the
     2,999 bins (pairs outside 0.25-300 GeV are in the files but in no bin: why we compare bins)

Step 14, with --catalog-dsn: the catalog (Postgres) is the commit point, so also check that
  5. the catalog has exactly one row for each part 0..next_part-1, nothing missing
  6. each row's rows/bytes equal the real object's (row count from the Parquet footer, size from S3)
  7. catalog rows add up to the checkpoint's rows

Step 15, with --api: the query API's histogram (no cut) must equal, in every bin, the histogram
  of the committed files up to the API's as_of_seq, computed here independently  (check 8)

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
    ap.add_argument("--s3-prefix", default=os.environ.get("S3_PREFIX", "dimuons"))
    ap.add_argument("--catalog-table", default=os.environ.get("CATALOG_TABLE", "lake_files"))
    ap.add_argument("--catalog-dsn", default=os.environ.get("CATALOG_DSN", ""))
    ap.add_argument("--api", default="", help="e.g. http://localhost:8094 (step 15)")
    args = ap.parse_args()

    # The trigger first, the bucket second: a file written in between has part >= next_part and is
    # set aside below. /lake?hist=1 gives counters and histogram from the same instant (one lock).
    st = get(f"{args.trigger}/lake?hist=1")
    api = get(f"{args.api}/histogram") if args.api else None   # before the bucket, so its files are all listed below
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

    ids, masses, real, per_file = [], [], {}, {}  # real: seq -> (rows, bytes) found in the bucket
    for s, info in committed:
        tb = lake.read(info.path, columns=["event_id", "mass"])
        real[s] = (tb.num_rows, info.size)
        ids.append(tb.column("event_id").to_numpy())
        masses.append(tb.column("mass").to_numpy())
        per_file[s] = np.histogram(masses[-1], bins=BINS)[0]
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

    if args.catalog_dsn:
        import catalog as cataloglib
        rows = cataloglib.Catalog(args.catalog_dsn, args.catalog_table).files()
        cat = {r["seq"]: r for r in rows if r["seq"] < st["next_part"]}
        ahead = [r["seq"] for r in rows if r["seq"] >= st["next_part"]]   # committed, checkpoint not yet
        rewritten = [r["seq"] for r in rows if r["writes"] > 1]
        print(f"catalog: {len(cat)} rows below next_part, {sum(r['rows'] for r in cat.values()):,} rows of data"
              + (f"; rows ahead of the checkpoint: {ahead}" if ahead else "")
              + (f"; rewritten after a crash: {rewritten}" if rewritten else ""))
        miss = sorted(set(range(st["next_part"])) - set(cat))
        check("catalog has a row for every part 0..next_part-1", not miss, f"missing rows: {miss[:10]}" if miss else "")
        bad = [s for s, r in cat.items() if real.get(s) != (r["rows"], r["bytes"])]
        check("each catalog row matches its object (rows, bytes)", not bad,
              f"differ: {[(s, (cat[s]['rows'], cat[s]['bytes']), real.get(s)) for s in bad[:3]]}" if bad else "")
        n = sum(r["rows"] for r in cat.values())
        check("catalog rows == rows in checkpoint", n == st["rows"], f"{n:,} vs {st['rows']:,}")
        unlisted = sorted(set(real) - set(cat))
        if unlisted:
            print(f"note: files without a catalog row (orphans, invisible to readers): {unlisted}")
    if api:
        upto = api["as_of_seq"]
        mine = sum((per_file[s] for s in per_file if s <= upto), np.zeros(len(BINS) - 1, dtype=np.int64))
        d = np.array(api["counts"], dtype=np.int64) - mine
        print(f"api: {api['files']} files up to part {upto}, {api['pairs_in_cut']:,} pairs in range, "
              f"cache {api['cache']}, redis {api['redis']}, {api['ms']} ms")
        check("API histogram == histogram of the same files (computed here), every bin", not d.any(),
              f"{int((d != 0).sum())} bins differ, total {int(d.sum()):+,}")
    print("MATCH" if ok else "MISMATCH")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
