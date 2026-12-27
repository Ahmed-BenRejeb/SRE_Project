"""Step 15: the query API. Serves the dimuon histogram from the LAKE (not from the trigger's RAM),
optionally with cuts the trigger never applied, and caches per-file results in Redis.

    GET /histogram?min_pt=20&max_eta=2.4
      1. ask the catalog: which files are committed?        (seq, writes) for each   [Postgres, replica]
      2. ask Redis for each file's histogram, ONE round trip  MGET h1:<seq>:<writes>:<cut> ...
      3. for the misses only: read the needed columns of that file from MinIO, histogram it,
         SET it in Redis (parallel, 8 threads)
      4. add the per-file histograms up and answer

Why cache per FILE and not the whole answer: files are immutable once committed, so a file's
histogram never changes, and a new file only costs one file read, not 160. Why `writes` is in
the key: a file rewritten after a crash (step 14) gets writes=2 and a NEW key, so a stale cached
result can never be served. No TTL is needed for correctness. That's "cache invalidation by
versioning": instead of deleting old entries, you stop asking for them. Redis evicts them (LRU).

Redis is only a cache: if it's down, we compute everything from MinIO (slower, still correct).

Usage:  uv run api.py [--addr 127.0.0.1:8094]   (needs S3_ENDPOINT, CATALOG_DSN, REDIS_URL, AWS_* env)
"""

import argparse
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import numpy as np
import psycopg
import redis
from psycopg import sql
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, disable_created_metrics, generate_latest

import lake as lakelib
from physics import BINS

disable_created_metrics()
M_REQ = Counter("api_requests", "HTTP requests to /histogram, by status code", ["code"])
M_DUR = Histogram("api_request_duration_seconds", "Time to answer GET /histogram",
                  buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30))
M_CACHE = Counter("api_cache_files", "Per-file histograms looked up in Redis, by result", ["result"])  # hit | miss
M_READ = Histogram("api_file_read_duration_seconds", "Read columns of one Parquet file from MinIO + histogram it",
                   buckets=(.01, .025, .05, .1, .25, .5, 1, 2.5, 5))
M_REDIS_ERR = Counter("api_redis_errors", "Redis calls that failed (we then compute from MinIO)")

CACHE_TTL = 7 * 24 * 3600   # not for correctness (the key is versioned), just so cut variants nobody asks for age out


def log(msg: str) -> None:
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def parse_cut(q: dict) -> tuple[float, float | None]:
    """min_pt: both muons above this pt (GeV). max_eta: both muons with |eta| below this.
    Rounded to 0.1 so that min_pt=20.00001 doesn't create a new cache entry for every file."""
    min_pt = round(float(q.get("min_pt", ["0"])[0]), 1)
    eta = q.get("max_eta", [""])[0]
    max_eta = round(float(eta), 1) if eta else None
    if not 0 <= min_pt <= 200 or (max_eta is not None and not 0 < max_eta <= 5):
        raise ValueError("min_pt must be 0..200 GeV, max_eta 0..5")
    return min_pt, max_eta


def cut_key(min_pt: float, max_eta: float | None) -> str:
    return f"pt{min_pt:g}" + (f"_eta{max_eta:g}" if max_eta is not None else "")


class Catalog:
    """One connection, reused, reopened if it breaks (a failover, a restart). A lock because the
    HTTP server runs each request in its own thread and a psycopg connection isn't for sharing
    between concurrent queries."""

    def __init__(self, dsn: str, table: str):
        self.dsn, self.conn, self.lock = dsn, None, threading.Lock()
        self.query = sql.SQL("SELECT seq, key, writes, rows FROM {} ORDER BY seq").format(sql.Identifier(table))

    def files(self) -> list[tuple[int, str, int, int]]:
        with self.lock:
            for attempt in (1, 2):
                try:
                    if self.conn is None or self.conn.closed:
                        self.conn = psycopg.connect(self.dsn, connect_timeout=3, autocommit=True)
                    return self.conn.execute(self.query).fetchall()
                except psycopg.OperationalError:
                    self.conn = None          # broken: reconnect once (catalog-ro may now be another pod)
                    if attempt == 2:
                        raise


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--addr", default="127.0.0.1:8094")
    ap.add_argument("--s3-endpoint", default=os.environ.get("S3_ENDPOINT", "http://localhost:9000"))
    ap.add_argument("--s3-bucket", default="tier0")
    ap.add_argument("--s3-prefix", default=os.environ.get("S3_PREFIX", "dimuons"))
    ap.add_argument("--catalog-table", default=os.environ.get("CATALOG_TABLE", "lake_files"))
    ap.add_argument("--catalog-dsn", default=os.environ.get("CATALOG_DSN", "postgresql://tier0:tier0-lab-only@localhost:5432/tier0"))
    ap.add_argument("--redis", default=os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
    ap.add_argument("--workers", type=int, default=8, help="files read from MinIO in parallel on cache misses")
    args = ap.parse_args()

    lake = lakelib.Lake(args.s3_endpoint, args.s3_bucket, args.s3_prefix)
    cat = Catalog(args.catalog_dsn, args.catalog_table)
    # socket timeouts: a hung Redis must not hang the API. It's a cache: give up fast and compute.
    rds = redis.Redis.from_url(args.redis, socket_timeout=0.5, socket_connect_timeout=0.5)
    pool = ThreadPoolExecutor(args.workers)
    stats = dict(requests=0, errors=0, cache_hits=0, cache_misses=0, redis_errors=0, last_ms=0.0,
                 last_files=0, last_hits=0, last_misses=0)
    slock = threading.Lock()

    def file_hist(key: str, min_pt: float, max_eta: float | None) -> np.ndarray:
        """Histogram of one file, reading only the columns this cut needs (that's Parquet's point)."""
        t = time.perf_counter()
        cols = ["mass"] + (["pt1", "pt2"] if min_pt > 0 else []) + (["eta1", "eta2"] if max_eta is not None else [])
        tb = lake.read(f"{args.s3_bucket}/{key}", columns=cols)
        m = tb.column("mass").to_numpy()
        keep = np.ones(len(m), dtype=bool)
        if min_pt > 0:
            keep &= (tb.column("pt1").to_numpy() > min_pt) & (tb.column("pt2").to_numpy() > min_pt)
        if max_eta is not None:
            keep &= (np.abs(tb.column("eta1").to_numpy()) < max_eta) & (np.abs(tb.column("eta2").to_numpy()) < max_eta)
        h = np.histogram(m[keep], bins=BINS)[0].astype(np.int32)
        M_READ.observe(time.perf_counter() - t)
        return h

    def histogram(min_pt: float, max_eta: float | None) -> dict:
        t0 = time.perf_counter()
        files = cat.files()                                          # 1. what is committed
        ck = cut_key(min_pt, max_eta)
        keys = [f"h1:{args.catalog_table}:{seq}:{writes}:{ck}" for seq, _, writes, _ in files]   # table: dev and prod share Redis
        redis_ok = True
        try:
            cached = rds.mget(keys) if keys else []                    # 2. one round trip for all files
        except redis.RedisError as e:
            M_REDIS_ERR.inc()
            redis_ok, cached = False, [None] * len(keys)
            log(f"redis down, computing from MinIO: {e}")
        total = np.zeros(len(BINS) - 1, dtype=np.int64)
        misses = [i for i, v in enumerate(cached) if v is None]
        for v in cached:
            if v is not None:
                total += np.frombuffer(v, dtype=np.int32)
        # 3. misses: read from MinIO in parallel (I/O bound: threads are fine despite the GIL)
        computed = list(pool.map(lambda i: file_hist(files[i][1], min_pt, max_eta), misses))
        for h in computed:
            total += h
        if computed and redis_ok:
            try:
                with rds.pipeline(transaction=False) as p:             # all SETs in one round trip
                    for i, h in zip(misses, computed):
                        p.set(keys[i], h.tobytes(), ex=CACHE_TTL)
                    p.execute()
            except redis.RedisError as e:
                M_REDIS_ERR.inc()
                redis_ok = False
                log(f"redis SET failed: {e}")
        hits = len(files) - len(misses)
        M_CACHE.labels("hit").inc(hits)
        M_CACHE.labels("miss").inc(len(misses))
        ms = round((time.perf_counter() - t0) * 1000, 1)
        with slock:
            stats.update(cache_hits=stats["cache_hits"] + hits, cache_misses=stats["cache_misses"] + len(misses),
                         redis_errors=stats["redis_errors"] + (not redis_ok), last_ms=ms,
                         last_files=len(files), last_hits=hits, last_misses=len(misses))
        return dict(lo=float(BINS[0]), hi=float(BINS[-1]), counts=total.tolist(), cut=ck,
                    files=len(files), rows=int(sum(r for *_, r in files)), pairs_in_cut=int(total.sum()),
                    as_of_seq=files[-1][0] if files else -1, cache=dict(hits=hits, misses=len(misses)),
                    redis="ok" if redis_ok else "down", ms=ms)

    class Handler(BaseHTTPRequestHandler):
        def _send(self, code, body: bytes, ctype="application/json"):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def do_GET(self):
            u = urlsplit(self.path)
            if u.path == "/histogram":
                t = time.perf_counter()
                with slock:
                    stats["requests"] += 1
                try:
                    code, out = 200, histogram(*parse_cut(parse_qs(u.query)))
                except ValueError as e:
                    code, out = 400, {"error": str(e)}
                except (psycopg.Error, OSError) as e:       # catalog or MinIO unreachable
                    code, out = 503, {"error": f"{type(e).__name__}: {e}"}
                    log(f"503: {e}")
                if code != 200:
                    with slock:
                        stats["errors"] += 1
                M_REQ.labels(str(code)).inc()
                M_DUR.observe(time.perf_counter() - t)
                self._send(code, json.dumps(out).encode())
            elif u.path == "/stats":
                with slock:
                    self._send(200, json.dumps(stats).encode())
            elif u.path == "/metrics":
                self._send(200, generate_latest(), CONTENT_TYPE_LATEST)
            elif u.path == "/healthz":
                self._send(200, b'{"ok":true}')
            else:
                self._send(404, b'{"error":"not found"}')

        def log_message(self, *a):
            pass

    host, port = args.addr.rsplit(":", 1)
    log(f"api on http://{args.addr}/histogram · catalog {args.catalog_dsn.split('@')[-1]} · redis {args.redis}")
    ThreadingHTTPServer((host, int(port)), Handler).serve_forever()


if __name__ == "__main__":
    main()
