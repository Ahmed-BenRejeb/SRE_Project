"""Step 8: the live trigger. Reads raw-events from Redpanda and builds the dimuon spectrum live.

    raw-events ──► consume batch ──► parse, dedupe by event_id ──► 2 opposite-charge muons?
                                                                   └─► mass ──► histogram (RAM)
    every --checkpoint-every s:  histogram + dedupe bitmap + offsets ──► one file, atomically
    every --png-every s:         histogram ──► docs/img/dimuon_live.png
    step 13, with --s3-endpoint: each selected pair also becomes a row ──► Parquet file in MinIO,
                                 written at a checkpoint, BEFORE the checkpoint that forgets the rows
    step 14, with --catalog-dsn: after the PUT, one row per file is committed to Postgres (the
                                 catalog). That commit is what makes a file count. Then the checkpoint.

Recovery: the checkpoint file is the source of truth for offsets, not Kafka's committed offsets.
State and the offsets it covers are written together, in one atomic rename, so after a crash we
resume from a point where "what we counted" and "where we are in the log" agree. Committing to
Kafka afterwards only feeds the lag numbers in `rpk group describe` and the lab.

HTTP endpoints (one small server thread):  GET /stats (JSON, for the lab) · /histogram (JSON, the
live plot) · /plot.png · /metrics (Prometheus, step 12) · /seen?start=&count= (packed bitmap, ledger)
· /lake (step 13: Parquet files written, rows pending)

Usage:  uv run trigger.py [--fresh] [--brokers localhost:19092] [--topic raw-events]
"""

import argparse
import json
import multiprocessing
import os
import signal
import threading
import time
from concurrent.futures import ProcessPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import numpy as np
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition
from prometheus_client import (CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, disable_created_metrics,
                               generate_latest)

import catalog as cataloglib
import lake as lakelib
from physics import BINS, MUON_MASS, pair_mass
from plotting import save_plot

ROOT = Path(__file__).resolve().parent.parent
# What a failed catalog commit can raise: Postgres errors (down, failover, auth) or socket errors.
psycopg_errors = (cataloglib.psycopg.Error, OSError)
N_EVENTS = 61_540_413  # entries in the ROOT file; event_id is the entry number, so ids are < this


def log(msg: str) -> None:
    """Print one timestamped line. flush=True: write it now, not when a buffer fills up
    (otherwise `kubectl logs` / the lab would show it late)."""
    print(time.strftime("%H:%M:%S"), msg, flush=True)


# ---- Prometheus metrics (step 12) -------------------------------------------------------------
# Prometheus pulls GET /metrics every few seconds and stores each number as a time series.
# Two kinds of numbers here, on purpose:
#  - Counters (trigger_messages_total, trigger_pairs_total): what THIS process did since it started.
#    They restart at 0 when the pod restarts, and Prometheus's rate() handles that reset.
#  - Gauges (trigger_state): the totals inside the histogram state, restored from the checkpoint.
#    They survive restarts, so they can't be counters (after a restart they'd jump back to the
#    checkpoint value, which rate() would misread as a reset and turn into a huge fake spike).
disable_created_metrics()   # skip the extra *_created series: we never query them
M_MESSAGES = Counter("trigger_messages", "Kafka messages handled by this process, by outcome",
                     ["outcome"])           # outcome = event | duplicate | bad | out_of_range
M_PAIRS = Counter("trigger_pairs", "Opposite-charge muon pairs added to the histogram by this process")
M_CKPT = Histogram("trigger_checkpoint_duration_seconds", "Time to write one checkpoint (fsync included)",
                   buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2.5))
# End-to-end latency ("freshness"): how old an event is when the trigger counts it =
# now - sent_at_ns (stamped by the sim when it sent the event). Covers sim -> ingest -> Redpanda ->
# trigger. Only valid because sim and trigger read the same clock (same machine); across machines
# you'd need synchronised clocks (NTP/PTP), or the number includes their offset.
# Buckets go up to 10 min: during a replay the trigger may run minutes behind (that IS the lag).
M_E2E = Histogram("trigger_event_age_seconds", "Event age when counted by the trigger (now - sent_at_ns)",
                  buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600))
G_STATE = Gauge("trigger_state", "Totals in the histogram state (restored from the checkpoint)", ["what"])
G_OFFSET = Gauge("trigger_next_offset", "Next offset the trigger will read, per partition", ["partition"])
G_CKPT_TS = Gauge("trigger_last_checkpoint_timestamp_seconds", "Unix time of the last checkpoint")
# Step 13: the Parquet lake.
M_LAKE_PUT = Histogram("trigger_lake_put_duration_seconds", "Time to build and PUT one Parquet file",
                       buckets=(.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10))
M_LAKE_ERR = Counter("trigger_lake_errors", "Parquet PUTs that failed (rows kept, retried next checkpoint)")
M_LAKE_OVERWRITE = Counter("trigger_lake_overwrites",
                           "PUTs that replaced an existing part file: an orphan left by a crash before its checkpoint")
M_CAT = Histogram("trigger_catalog_commit_duration_seconds", "Time to connect + UPSERT one catalog row",
                  buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5))
M_CAT_ERR = Counter("trigger_catalog_errors", "Catalog commits that failed (file left as an orphan, retried)")
G_LAKE = Gauge("trigger_lake_state", "Lake totals in the checkpoint (files, rows, bytes, pending_rows)", ["what"])


class State:
    """Everything that must survive a restart, and must be saved *together*:
    the histogram, which event_ids it already contains, and the log offsets it covers."""

    def __init__(self, n_ids: int):
        self.counts = np.zeros(len(BINS) - 1, dtype=np.int64)
        self.seen = np.zeros(n_ids, dtype=bool)  # dedupe bitmap: 1 byte per id in RAM (61.5 MB)
        self.offsets: dict[int, int] = {}       # partition -> next offset to read
        # key order = display order in the lab card: primary (selected) first, then events, duplicates
        self.c = dict(selected=0, events=0, duplicates=0, bad=0, messages=0, out_of_range=0)
        # Step 13. Rows selected but not yet in a Parquet file. They are saved IN the checkpoint, so
        # moving the offsets forward never forgets them: after a crash they come back from the file.
        self.pending: list[dict] = []           # chunks of {column: array}, one per batch
        self.pending_rows = 0
        # seq = number of the next part file. files/rows/bytes = what the bucket holds, as of this
        # checkpoint. missing = pairs counted while the lake was off (or before it existed).
        # pending_since = wall time of the oldest pending row (age-based flush survives restarts).
        self.lake = dict(seq=0, files=0, rows=0, bytes=0, missing=0, pending_since=0.0)

    def save(self, path: Path, topic: str) -> None:
        tmp = path.with_suffix(".tmp")
        parts = sorted(self.offsets)
        with open(tmp, "wb") as f:
            np.savez(f, counts=self.counts, seen=np.packbits(self.seen), n_ids=len(self.seen),
                     parts=np.array(parts, dtype=np.int64),
                     offs=np.array([self.offsets[p] for p in parts], dtype=np.int64),
                     counters=json.dumps(self.c), topic=topic, lake=json.dumps(self.lake),
                     **{f"p_{k}": v for k, v in lakelib.concat_rows(self.pending).items()})
            f.flush()
            os.fsync(f.fileno())          # bytes are on disk before the rename makes them visible
        os.replace(tmp, path)             # atomic: a reader sees the old file or the new one, never half
        d = os.open(path.parent, os.O_DIRECTORY)
        os.fsync(d)                       # make the rename itself durable
        os.close(d)

    # @classmethod: called on the class itself (State.load(...)), and `cls` is State. Used here as
    # a second constructor: build a State from a file instead of from scratch.
    @classmethod
    def load(cls, path: Path, topic: str, n_ids: int) -> "State":
        z = np.load(path)
        if str(z["topic"]) != topic:
            raise SystemExit(f"checkpoint {path} is for topic {z['topic']}, not {topic}: use --fresh")
        s = cls(int(z["n_ids"]))
        s.counts = z["counts"].copy()
        s.seen = np.unpackbits(z["seen"], count=int(z["n_ids"])).astype(bool)
        s.offsets = {int(p): int(o) for p, o in zip(z["parts"], z["offs"])}
        s.c = json.loads(str(z["counters"]))
        if "lake" in z:
            s.lake = json.loads(str(z["lake"]))
            rows = {c: z[f"p_{c}"] for c in lakelib.COLUMNS}
            s.pending, s.pending_rows = ([rows], len(rows["mass"])) if len(rows["mass"]) else ([], 0)
        else:   # a checkpoint from before step 13: none of its pairs are in the lake
            s.lake["missing"] = s.c["selected"]
        return s


# `-> ...` and `: bytes` are type hints: documentation for readers and tools, not enforced at runtime.
def parse(raw: bytes):
    """Return (event_id, pair, sent_at_ns) for a valid v1 event, where pair is None unless the
    event has exactly two opposite-charge muons. Raise ValueError/KeyError/TypeError for a bad message.
    Ingest already validated it; we check again because a topic accepts bytes from anyone
    (your rpk messages, an old producer...). One bad message must not crash the consumer."""
    ev = json.loads(raw)
    if ev["v"] != 1:
        raise ValueError("unknown version")
    eid, muons, sent = ev["event_id"], ev["muons"], ev.get("sent_at_ns", 0)
    if type(eid) is not int or eid < 0 or not isinstance(muons, list):
        raise ValueError("bad event_id or muons")
    if len(muons) != 2:
        return eid, None, sent
    a, b = muons
    if a["charge"] == b["charge"]:
        return eid, None, sent
    pair = (float(a["pt"]), float(a["eta"]), float(a["phi"]),
            float(b["pt"]), float(b["eta"]), float(b["phi"]))
    return eid, pair, sent


def apply_batch(state: State, msgs, collect: bool = False) -> list:
    """Process one batch of Kafka messages: move the bookmarks, skip bad messages and duplicates,
    then compute all the pair masses of the batch at once (numpy, much faster than one by one)
    and add them to the histogram. collect=True (lake on): also keep each pair as a pending row.
    Returns the sent_at_ns of every newly counted event (for the end-to-end latency metric)."""
    pairs, sent_times = [], []
    where = []                               # (event_id, partition, offset) of each pair
    c = state.c
    for m in msgs:
        if m.error():
            if m.error().code() != KafkaError._PARTITION_EOF:
                log(f"consume error: {m.error()}")
            continue
        state.offsets[m.partition()] = m.offset() + 1
        c["messages"] += 1
        try:
            eid, pair, sent = parse(m.value())
        except (ValueError, KeyError, TypeError) as e:
            c["bad"] += 1
            if c["bad"] <= 5:
                log(f"bad message p{m.partition()}@{m.offset()}: {e!r}  {m.value()[:80]!r}")
            continue
        if eid >= len(state.seen):
            c["out_of_range"] += 1
            continue
        if state.seen[eid]:                 # already in the histogram: a replay or a producer retry
            c["duplicates"] += 1
            continue
        state.seen[eid] = True
        c["events"] += 1
        sent_times.append(sent)
        if pair:
            pairs.append(pair)
            where.append((eid, m.partition(), m.offset()))
    if pairs:
        p = np.array(pairs, dtype=np.float64).astype(np.float32)  # back to the exact float32 values
        mass = np.full(len(p), MUON_MASS, dtype=np.float32)
        m = pair_mass((p[:, 0], p[:, 1], p[:, 2], mass), (p[:, 3], p[:, 4], p[:, 5], mass))
        state.counts += np.histogram(m, bins=BINS)[0]
        c["selected"] += len(pairs)
        if collect:
            w = np.array(where, dtype=np.int64)
            state.pending.append(dict(
                event_id=w[:, 0], partition=w[:, 1].astype(np.int16), offset=w[:, 2], mass=m,
                pt1=p[:, 0], eta1=p[:, 1], phi1=p[:, 2], pt2=p[:, 3], eta2=p[:, 4], phi2=p[:, 5]))
            if not state.pending_rows:
                state.lake["pending_since"] = time.time()
            state.pending_rows += len(pairs)
        else:
            state.lake["missing"] += len(pairs)
    return sent_times


def main():
    """Load the checkpoint (or start fresh), join the consumer group, serve HTTP, then loop:
    consume a batch -> apply it -> every few seconds checkpoint and draw the PNG. On SIGTERM or
    Ctrl-C: one last checkpoint, then leave the group cleanly."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--brokers", default="localhost:19092")
    ap.add_argument("--topic", default="raw-events")
    ap.add_argument("--group", default="trigger")
    ap.add_argument("--checkpoint", type=Path, default=ROOT / "trigger" / "state" / "checkpoint.npz")
    ap.add_argument("--checkpoint-every", type=float, default=5.0, help="seconds")
    ap.add_argument("--png", type=Path, default=ROOT / "docs" / "img" / "dimuon_live.png")
    ap.add_argument("--png-every", type=float, default=10.0, help="seconds")
    # Freshness (T00.5): consume() returns when it has 5,000 messages OR this timeout passed. At a
    # few thousand events/s a batch never fills, so every event waited for the timeout: 0.5 s gave
    # a median event age of 326 ms; 0.05 s gives 33 ms (measured, 2k events/s).
    ap.add_argument("--poll-timeout", type=float, default=0.05,
                    help="max seconds consume() waits to fill a batch of 5,000")
    ap.add_argument("--addr", default="127.0.0.1:8092", help="host:port for GET /stats, /histogram, /plot.png")
    ap.add_argument("--fresh", action="store_true", help="delete the checkpoint and start from offset 0")
    # Step 13: the lake. Off unless an endpoint is given (env S3_ENDPOINT works too, for k8s/compose).
    ap.add_argument("--s3-endpoint", default=os.environ.get("S3_ENDPOINT", ""), help="e.g. http://minio:9000")
    ap.add_argument("--s3-bucket", default="tier0")
    ap.add_argument("--s3-prefix", default=os.environ.get("S3_PREFIX", "dimuons"))
    ap.add_argument("--lake-rows", type=int, default=100_000, help="write a file once this many rows are pending")
    ap.add_argument("--lake-age", type=float, default=60.0, help="... or once the oldest pending row is this old (s)")
    ap.add_argument("--lake-max-pending", type=int, default=1_000_000,
                    help="stop reading Kafka (pause) while this many rows wait for a file: MinIO down = backpressure")
    ap.add_argument("--fault-crash-after-put", type=int, default=-1, metavar="SEQ",
                    help="drill: kill -9 ourselves right after writing part-SEQ for the first time, before the checkpoint")
    # Step 14: the catalog (Postgres). Off unless a DSN is given; only used together with the lake.
    ap.add_argument("--catalog-dsn", default=os.environ.get("CATALOG_DSN", ""),
                    help="e.g. postgresql://tier0:...@catalog-rw:5432/tier0")
    ap.add_argument("--catalog-table", default=os.environ.get("CATALOG_TABLE", "lake_files"))
    ap.add_argument("--fault-crash-after-commit", type=int, default=-1, metavar="SEQ",
                    help="drill: kill -9 ourselves right after committing part-SEQ's catalog row, before the checkpoint")
    args = ap.parse_args()

    args.checkpoint.parent.mkdir(parents=True, exist_ok=True)
    if args.fresh and args.checkpoint.exists():
        args.checkpoint.unlink()
        log(f"--fresh: deleted {args.checkpoint}")
    if args.checkpoint.exists():
        state = State.load(args.checkpoint, args.topic, N_EVENTS)
        log(f"restored checkpoint: {state.c['events']:,} events, offsets {state.offsets}")
    else:
        state = State(N_EVENTS)
        log("no checkpoint: starting from the beginning of the topic")
    restored = dict(state.offsets)

    lake = catalog = None
    if args.s3_endpoint:
        # No waiting for MinIO here: k8s gives no start order, and "MinIO not up yet" is the same
        # situation as "MinIO died": keep counting, keep the rows, PUT when it answers.
        lake = lakelib.Lake(args.s3_endpoint, args.s3_bucket, args.s3_prefix)
        catalog = cataloglib.Catalog(args.catalog_dsn, args.catalog_table) if args.catalog_dsn else None
        log(f"lake: s3://{args.s3_bucket}/{args.s3_prefix}/ next part {state.lake['seq']:08d}, "
            f"{state.pending_rows:,} rows pending from the checkpoint")

    consumer = Consumer({
        "bootstrap.servers": args.brokers,
        "group.id": args.group,
        "enable.auto.commit": False,      # we commit ourselves, only after a checkpoint
        "auto.offset.reset": "earliest",
    })

    # Fail loudly if the checkpoint doesn't belong to this topic's history (e.g. topic recreated).
    for p, off in restored.items():
        lo, hi = consumer.get_watermark_offsets(TopicPartition(args.topic, p), timeout=10)
        if off > hi:
            raise SystemExit(f"checkpoint says partition {p} offset {off}, but the topic ends at {hi}: "
                             f"was the topic recreated? Run with --fresh.")
        if off < lo:
            log(f"WARNING: partition {p}: offsets {off}..{lo - 1} were deleted by retention before "
                f"we read them: {lo - off:,} events lost to the histogram")

    def on_assign(c, parts):
        # Our checkpoint decides where to read, not the group's committed offset.
        for tp in parts:
            tp.offset = state.offsets.get(tp.partition, OFFSET_BEGINNING)
        log("assigned " + ", ".join(f"p{tp.partition}@{'start' if tp.offset < 0 else tp.offset}" for tp in parts))
        c.assign(parts)

    def on_revoke(c, parts):
        log("revoked " + ", ".join(f"p{tp.partition}" for tp in parts))

    consumer.subscribe([args.topic], on_assign=on_assign, on_revoke=on_revoke)

    lock = threading.Lock()
    info = dict(checkpoints=0, last_checkpoint_ns=0, checkpoint_ms=0.0, pngs=0,
                lake_errors=0, lake_overwrites=0, lake_put_ms=0.0, lake_paused=False, lake_bucket_ok=False,
                cat_errors=0, cat_ms=0.0, cat_rewrites=0)
    started_ns = time.time_ns()

    class Handler(BaseHTTPRequestHandler):
        """The HTTP endpoints. Runs in its own thread, so it reads the state under `lock`
        (the main loop may be changing it at that very moment)."""

        def _send(self, code, body: bytes, ctype="application/json"):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Access-Control-Allow-Origin", "*")   # the lab page fetches /histogram
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass                           # the client hung up first (a probe or curl timing out): harmless

        def do_GET(self):
            if self.path == "/stats":
                with lock:
                    out = dict(state.c, in_histogram=int(state.counts.sum()), **info,
                               offsets={str(k): v for k, v in sorted(state.offsets.items())})
                out.update(started_ns=started_ns, pid=os.getpid())
                self._send(200, json.dumps(out).encode())
            elif self.path.split("?")[0] == "/lake":
                with lock:   # ?hist=1: the histogram too, from the same instant (lake_check.py needs both to agree)
                    out = lake_stats()
                    if "hist=1" in self.path:
                        out["counts"] = state.counts.tolist()
                        pend = lakelib.concat_rows(state.pending)["mass"]
                        out["pending_counts"] = np.histogram(pend, bins=BINS)[0].tolist()
                self._send(200, json.dumps(out).encode())
            elif self.path == "/histogram":
                with lock:
                    counts = state.counts.tolist()
                body = {"lo": float(BINS[0]), "hi": float(BINS[-1]), "counts": counts}
                self._send(200, json.dumps(body).encode())
            elif self.path == "/metrics":
                # Gauges are filled in right now, at scrape time, from the current state.
                with lock:
                    for k, v in state.c.items():
                        G_STATE.labels(k).set(v)
                    G_STATE.labels("in_histogram").set(int(state.counts.sum()))
                    for p, o in state.offsets.items():
                        G_OFFSET.labels(str(p)).set(o)
                    for k in ("files", "rows", "bytes"):
                        G_LAKE.labels(k).set(state.lake[k])
                    G_LAKE.labels("pending_rows").set(state.pending_rows)
                self._send(200, generate_latest(), CONTENT_TYPE_LATEST)
            elif self.path.split("?")[0] == "/seen":
                # The "seen" list for event_ids [start, start+count), packed 8 ids per byte.
                # The ledger (T00.5) compares it with what is in Kafka to find lost events.
                q = parse_qs(urlsplit(self.path).query)
                start = int(q.get("start", ["0"])[0])
                count = int(q.get("count", [str(len(state.seen) - start)])[0])
                with lock:
                    body = np.packbits(state.seen[start:start + count]).tobytes()
                self._send(200, body, "application/octet-stream")
            elif self.path.split("?")[0] == "/plot.png" and args.png.exists():
                self._send(200, args.png.read_bytes(), "image/png")
            else:
                self._send(404, b'{"error":"not found"}')

        def log_message(self, *a):
            pass

    host, port = args.addr.rsplit(":", 1)
    httpd = ThreadingHTTPServer((host, int(port)), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    log(f"stats on http://{args.addr}/stats · topic {args.topic} · group {args.group}")

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    def lake_stats() -> dict:
        """The lab's MinIO card (GET /lake). Caller holds the lock."""
        L = state.lake
        return dict(files=L["files"], rows=L["rows"], pending=state.pending_rows, bytes=L["bytes"],
                    next_part=L["seq"], missing=L["missing"], enabled=bool(lake), paused=info["lake_paused"],
                    errors=info["lake_errors"], overwrites=info["lake_overwrites"], put_ms=info["lake_put_ms"],
                    catalog=bool(catalog), committed=L["files"] if catalog else 0,   # files the catalog knows
                    catalog_errors=info["cat_errors"], catalog_ms=info["cat_ms"],
                    catalog_rewrites=info["cat_rewrites"],
                    # the invariant lake_check.py proves against the bucket itself:
                    check=L["rows"] + state.pending_rows + L["missing"] == state.c["selected"])

    def flush_lake() -> bool:
        """Write all pending rows as part-<seq>, then (under the lock) move seq on and forget them.
        Order matters: PUT first, checkpoint after. A crash between the two leaves an orphan file
        that the restarted trigger overwrites (same seq, same name). Never the reverse order:
        a checkpoint that forgot rows that never reached MinIO = rows lost for good."""
        seq = state.lake["seq"]
        rows = lakelib.concat_rows(state.pending)    # only this thread changes pending: no lock needed to read
        t = time.perf_counter()
        try:
            if not info["lake_bucket_ok"]:
                lake.ensure_bucket()         # first successful contact: create the bucket if needed
                info["lake_bucket_ok"] = True
            existed = lake.exists(seq)
            nbytes = lake.put(seq, rows)
        except OSError as e:
            M_LAKE_ERR.inc()
            info["lake_errors"] += 1
            log(f"lake: PUT part-{seq:08d} failed, keeping {state.pending_rows:,} rows for the next try: {e}")
            return False
        dt = time.perf_counter() - t
        M_LAKE_PUT.observe(dt)
        info["lake_put_ms"] = round(dt * 1000, 1)
        if existed:
            M_LAKE_OVERWRITE.inc()
            info["lake_overwrites"] += 1
            log(f"lake: overwrote part-{seq:08d}: an orphan (left by a crash, or by a failed catalog commit)")
        log(f"lake: wrote part-{seq:08d} ({len(rows['mass']):,} rows, {nbytes / 1e6:.2f} MB) in {dt * 1000:.0f} ms")
        if seq == args.fault_crash_after_put and not existed:
            log(f"FAULT: kill -9 after PUT part-{seq:08d}, before its checkpoint")
            os._exit(137)
        if catalog:
            # ② the commit point. If this fails, the file we just PUT is an orphan: no row = it does
            # not exist for readers. Keep the rows; the next try PUTs the same name and commits again.
            t = time.perf_counter()
            try:
                writes = catalog.upsert(cataloglib.describe(seq, lakelib.key_for(lake.prefix, seq), rows, nbytes))
            except psycopg_errors as e:
                M_CAT_ERR.inc()
                info["cat_errors"] += 1
                log(f"catalog: commit of part-{seq:08d} failed, file left as an orphan, rows kept: {e}")
                return False
            dt = time.perf_counter() - t
            M_CAT.observe(dt)
            info["cat_ms"] = round(dt * 1000, 1)
            if writes > 1:
                info["cat_rewrites"] += 1
                log(f"catalog: row {seq} rewritten (writes={writes}): we crashed after committing it last time")
            if seq == args.fault_crash_after_commit and writes == 1:
                log(f"FAULT: kill -9 after committing catalog row {seq}, before the checkpoint")
                os._exit(137)
        with lock:
            L = state.lake
            L.update(seq=seq + 1, files=L["files"] + 1, rows=L["rows"] + len(rows["mass"]),
                     bytes=L["bytes"] + nbytes, pending_since=0.0)
            state.pending, state.pending_rows = [], 0
        return True

    def lake_due(final: bool) -> bool:
        if not (lake and state.pending_rows):
            return False
        age = time.time() - state.lake["pending_since"]
        return final or state.pending_rows >= args.lake_rows or age >= args.lake_age

    saved_at = (state.c["messages"], state.lake["seq"])  # nothing new since the last checkpoint -> skip writing it

    def checkpoint(final: bool = False):
        """(Step 13: first write a Parquet file if one is due.) Save state + offsets atomically,
        THEN commit the offsets to Kafka (for lag display).
        `nonlocal saved_at`: assign to the variable of main(), not create a new local one."""
        nonlocal saved_at
        if lake_due(final):
            flush_lake()
        if (state.c["messages"], state.lake["seq"]) == saved_at and args.checkpoint.exists():
            return
        t = time.perf_counter()
        with lock:
            state.save(args.checkpoint, args.topic)
            offs = [TopicPartition(args.topic, p, o) for p, o in state.offsets.items()]
            saved_at = (state.c["messages"], state.lake["seq"])
        info.update(checkpoints=info["checkpoints"] + 1, last_checkpoint_ns=time.time_ns(),
                    checkpoint_ms=round((time.perf_counter() - t) * 1000, 1))
        M_CKPT.observe(time.perf_counter() - t)
        G_CKPT_TS.set(time.time())
        if offs:
            try:   # after the checkpoint, never before: a committed offset must never be ahead of saved state
                consumer.commit(offsets=offs, asynchronous=False)
            except Exception as e:  # noqa: BLE001 (e.g. mid-rebalance) — harmless, we resume from the file
                log(f"commit skipped: {e}")

    # The plot is drawn in a separate PROCESS. Drawing it in this loop froze consumption for ~2 s
    # every 10 s: that was the whole p99 tail of event age (2.44 s → 96 ms with drawing off,
    # measured). A thread wouldn't help: matplotlib holds Python's GIL while it renders.
    # "spawn": a fresh interpreter, not a fork of this one (forking a process that has Kafka client
    # threads running can copy a lock in the "held" state into the child and deadlock it).
    plotter = ProcessPoolExecutor(max_workers=1, mp_context=multiprocessing.get_context("spawn"))
    plot_job = None

    def png():
        """Hand a copy of the histogram (24 KB) to the plotter process and return at once. If the
        previous drawing isn't finished, skip this round: a late plot is fine, a stalled loop isn't."""
        nonlocal plot_job
        if plot_job is not None:
            if not plot_job.done():
                return
            if plot_job.exception():
                log(f"plot failed: {plot_job.exception()!r}")
        with lock:
            counts = state.counts.copy()
            c = dict(state.c)
        if not counts.any():   # nothing to draw yet (a log axis can't show all-zero bins)
            return
        plot_job = plotter.submit(save_plot, counts, f"LIVE from Kafka · {c['events']:,} events · "
                                  f"{c['selected']:,} opposite-charge pairs", args.png)
        info["pngs"] += 1

    next_ckpt = time.monotonic() + args.checkpoint_every
    next_png = time.monotonic()
    next_log, last_msgs = time.monotonic() + 5, state.c["messages"]
    while not stop.is_set():
        # Backpressure (step 13): if MinIO is down, rows pile up in RAM. Past --lake-max-pending we
        # PAUSE the partitions: consume() still runs (so we stay in the group and the checkpoint
        # loop keeps retrying the PUT) but returns nothing. The backlog then waits in Kafka, which
        # is built to hold it, instead of in our memory, which isn't.
        full = lake is not None and state.pending_rows >= args.lake_max_pending
        if full != info["lake_paused"]:
            (consumer.pause if full else consumer.resume)(consumer.assignment())
            info["lake_paused"] = full
            log(f"lake: {'PAUSED reading Kafka' if full else 'resumed'}: {state.pending_rows:,} rows pending")
        elif full:
            consumer.pause(consumer.assignment())   # a rebalance may have handed us unpaused partitions
        msgs = consumer.consume(num_messages=5000, timeout=args.poll_timeout)
        if msgs:
            with lock:
                before = dict(state.c)
                sent_times = apply_batch(state, msgs, collect=lake is not None)
                # metrics: what this batch did = the change in each counter
                for outcome, key in (("event", "events"), ("duplicate", "duplicates"), ("bad", "bad"),
                                     ("out_of_range", "out_of_range")):
                    M_MESSAGES.labels(outcome).inc(state.c[key] - before[key])
                M_PAIRS.inc(state.c["selected"] - before["selected"])
            now_ns = time.time_ns()
            for sent in sent_times:      # outside the lock: observing doesn't touch the state
                if sent:
                    M_E2E.observe((now_ns - sent) / 1e9)
        now = time.monotonic()
        if now >= next_ckpt:
            checkpoint()
            next_ckpt = now + args.checkpoint_every
        if now >= next_png:
            png()
            next_png = now + args.png_every
        if now >= next_log:
            c = state.c
            log(f"messages={c['messages']:,} (+{(c['messages'] - last_msgs) / 5:,.0f}/s) events={c['events']:,} "
                f"pairs={c['selected']:,} dup={c['duplicates']:,} bad={c['bad']:,}")
            next_log, last_msgs = now + 5, c["messages"]

    log("stopping: final checkpoint")
    checkpoint(final=True)
    if plot_job is not None:
        try:
            plot_job.result(timeout=30)   # let a drawing in progress finish before the final one
        except Exception as e:            # noqa: BLE001: a failed plot must not stop a clean shutdown
            log(f"plot failed: {e!r}")
    png()
    plotter.shutdown(wait=True)       # the final plot is written before we exit
    consumer.close()   # leave the group now, so a replacement gets the partitions without waiting ~45 s
    c = state.c
    log(f"final: messages={c['messages']:,} events={c['events']:,} pairs={c['selected']:,} "
        f"dup={c['duplicates']:,} bad={c['bad']:,} in_histogram={int(state.counts.sum()):,}")


if __name__ == "__main__":
    main()
