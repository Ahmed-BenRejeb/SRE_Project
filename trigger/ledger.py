"""T00.5: the ledger. Per-event_id accounting: was every event that was sent stored, and counted, exactly once?

Like a bank reconciling two books, it compares three records, event_id by event_id:

    expected   the event_ids a run sent (a range: --start / --count, e.g. 0..61,540,412 for a full replay)
    in Kafka   how many times each event_id is in raw-events  (this program, consumer group "ledger")
    counted    which event_ids the trigger put in its histogram  (the trigger's "seen" list, GET /seen)

    expected but 0 times in Kafka   -> lost BEFORE Kafka   (sender failure, or ingest said 202 without storing)
    2+ times in Kafka               -> duplicated in Kafka (retries, replays; harmless only if deduped later)
    in Kafka but not counted        -> lost AFTER Kafka    (or the trigger simply hasn't caught up: check lag)
    counted                         -> made it end to end. The histogram counts each id at most once.

It reads the event_id from the message KEY ("dataset/event_id", set by ingest), not from the JSON
body: no parsing, so it stays cheap and is never the bottleneck. It is its own consumer group, so
it reads the topic independently and never slows the trigger.

State (a count per event_id + the offsets it covers) is checkpointed exactly like the trigger's:
one file, written atomically, offsets committed to Kafka only after it.

Usage:
  uv run ledger.py serve  [--brokers localhost:19092] [--trigger http://localhost:8092] [--fresh]
  uv run ledger.py report [--url http://localhost:8093] [--start 0] [--count 61540413]
"""

import argparse
import json
import os
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from urllib.request import urlopen

import numpy as np
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, disable_created_metrics, generate_latest

ROOT = Path(__file__).resolve().parent.parent
N_EVENTS = 61_540_413
DATASET = b"cms2012bc_dimu"


def log(msg: str) -> None:
    """One timestamped line on stdout, flushed immediately."""
    print(time.strftime("%H:%M:%S"), msg, flush=True)


disable_created_metrics()
M_MESSAGES = Counter("ledger_messages", "Kafka messages read by the ledger, by outcome", ["outcome"])
G_STATE = Gauge("ledger_state", "Ledger totals (restored from its checkpoint)", ["what"])
G_RECON = Gauge("ledger_reconcile", "Last background reconciliation with the trigger (every 30 s)", ["what"])


class Ledger:
    """How many times each event_id is in Kafka (uint8, saturating at 255), and the offsets covered."""

    def __init__(self, n_ids: int):
        self.copies = np.zeros(n_ids, dtype=np.uint8)   # 61.5 MB: one byte per event_id
        self.offsets: dict[int, int] = {}
        self.c = dict(messages=0, distinct=0, extra_copies=0, other_dataset=0, bad_key=0)

    def apply(self, msgs) -> dict:
        """Count one batch of messages. Returns how many of each outcome, for the metrics."""
        out = dict(new=0, copy=0, other=0, bad=0)
        for m in msgs:
            if m.error():
                if m.error().code() != KafkaError._PARTITION_EOF:
                    log(f"consume error: {m.error()}")
                continue
            self.offsets[m.partition()] = m.offset() + 1
            self.c["messages"] += 1
            # key = b"cms2012bc_dimu/123": split at the LAST "/" (rpartition) into dataset and id
            dataset, _, eid = (m.key() or b"").rpartition(b"/")
            if dataset != DATASET:
                self.c["other_dataset"] += 1            # e.g. oha load tests ("oha/1"), rpk messages
                out["other"] += 1
                continue
            try:
                i = int(eid)
            except ValueError:
                i = -1
            if not 0 <= i < len(self.copies):
                self.c["bad_key"] += 1
                out["bad"] += 1
                continue
            n = int(self.copies[i])
            if n == 0:
                self.c["distinct"] += 1
                out["new"] += 1
            else:
                self.c["extra_copies"] += 1
                out["copy"] += 1
            self.copies[i] = min(255, n + 1)
        return out

    def save(self, path: Path, topic: str) -> None:
        """Atomic checkpoint: tmp file -> fsync -> rename -> fsync the directory (as in trigger.py)."""
        tmp = path.with_suffix(".tmp")
        parts = sorted(self.offsets)
        with open(tmp, "wb") as f:
            np.savez(f, copies=self.copies, parts=np.array(parts, dtype=np.int64),
                     offs=np.array([self.offsets[p] for p in parts], dtype=np.int64),
                     counters=json.dumps(self.c), topic=topic)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        d = os.open(path.parent, os.O_DIRECTORY)
        os.fsync(d)
        os.close(d)

    @classmethod
    def load(cls, path: Path, topic: str) -> "Ledger":
        """Rebuild the ledger from its checkpoint (refuses a checkpoint made for another topic)."""
        z = np.load(path)
        if str(z["topic"]) != topic:
            raise SystemExit(f"checkpoint {path} is for topic {z['topic']}, not {topic}: use --fresh")
        led = cls(len(z["copies"]))
        led.copies = z["copies"].copy()
        led.offsets = {int(p): int(o) for p, o in zip(z["parts"], z["offs"])}
        led.c = json.loads(str(z["counters"]))
        return led


def id_span(a: np.ndarray, chunk: int = 4_000_000):
    """First and last index where a is non-zero, scanning in chunks (None if all zero).
    np.flatnonzero(a) on the whole array would list EVERY non-zero index at 8 bytes each:
    187 MB for 23.4M ids. That array, kept alive by the background loop, was the second
    half of incident 001."""
    first = last = None
    for s in range(0, len(a), chunk):
        c = a[s:s + chunk]
        if c.any():
            idx = np.flatnonzero(c)            # at most 4M indices (32 MB), freed right away
            first = s + int(idx[0]) if first is None else first
            last = s + int(idx[-1])
    return first, last


def fetch_seen(trigger: str, start: int, count: int) -> np.ndarray:
    """The trigger's seen list for event_ids [start, start+count), as a bool array."""
    with urlopen(f"{trigger}/seen?start={start}&count={count}", timeout=30) as r:
        packed = np.frombuffer(r.read(), dtype=np.uint8)
    return np.unpackbits(packed, count=count).astype(bool)


def fetch_json(url: str):
    """GET a JSON document, or None if it can't be reached."""
    try:
        with urlopen(url, timeout=5) as r:
            return json.load(r)
    except (OSError, ValueError):
        return None


def reconcile(copies: np.ndarray, seen: np.ndarray, start: int, chunk: int = 4_000_000) -> dict:
    """Compare the two books over one window of event_ids. Pure numpy, no I/O.

    Works in chunks of 4M ids so memory stays small: every comparison makes a temporary array of
    one byte per id, and doing all 61.5M at once (plus an int64 copy, 8 bytes per id) got the
    ledger OOM-killed at its 512 Mi limit. Measured, then fixed: see incidents/."""
    r = dict(expected=int(len(copies)), in_kafka=0, lost_before_kafka=0, duplicated_ids_in_kafka=0,
             extra_copies_in_kafka=0, counted_by_trigger=0, in_kafka_not_counted=0,
             counted_not_in_ledger=0, lost_end_to_end=0, sample_lost_before_kafka=[], sample_in_kafka_not_counted=[])
    for a in range(0, len(copies), chunk):
        c, sn = copies[a:a + chunk], seen[a:a + chunk]
        in_kafka = c > 0
        n_in = int(np.count_nonzero(in_kafka))
        r["in_kafka"] += n_in
        r["lost_before_kafka"] += len(c) - n_in
        r["duplicated_ids_in_kafka"] += int(np.count_nonzero(c > 1))
        r["extra_copies_in_kafka"] += int(c.sum(dtype=np.int64)) - n_in      # total copies - ids present
        r["counted_by_trigger"] += int(np.count_nonzero(sn))
        not_counted = in_kafka & ~sn
        r["in_kafka_not_counted"] += int(np.count_nonzero(not_counted))
        r["counted_not_in_ledger"] += int(np.count_nonzero(sn & ~in_kafka))  # only if the ledger lags the trigger
        r["lost_end_to_end"] += len(sn) - int(np.count_nonzero(sn))
        for key, mask in (("sample_lost_before_kafka", ~in_kafka), ("sample_in_kafka_not_counted", not_counted)):
            if len(r[key]) < 10:                                            # first few ids, for debugging
                r[key] += (np.flatnonzero(mask)[:10 - len(r[key])] + start + a).tolist()
    return r


def serve(args):
    """Consume raw-events as group "ledger", keep the per-id counts, serve /stats /report /metrics."""
    args.checkpoint.parent.mkdir(parents=True, exist_ok=True)
    if args.fresh and args.checkpoint.exists():
        args.checkpoint.unlink()
    led = Ledger.load(args.checkpoint, args.topic) if args.checkpoint.exists() else Ledger(N_EVENTS)
    log(f"ledger: {led.c['distinct']:,} distinct event_ids so far, offsets {led.offsets}")

    consumer = Consumer({"bootstrap.servers": args.brokers, "group.id": args.group,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})

    def on_assign(c, parts):
        for tp in parts:                       # our checkpoint decides where to resume, as in the trigger
            tp.offset = led.offsets.get(tp.partition, OFFSET_BEGINNING)
        c.assign(parts)
    consumer.subscribe([args.topic], on_assign=on_assign)

    lock = threading.Lock()
    recon = {}                                 # last background reconciliation
    hw = {}                                    # partition -> high watermark, refreshed by the MAIN loop only

    def lag(offsets):
        """Messages not yet read, summed over partitions (high watermark - next offset).
        Uses the cached hw: the HTTP threads never call the Kafka client (see refresh_hw)."""
        return sum(max(0, h - int(offsets.get(p, offsets.get(str(p), 0)))) for p, h in hw.items())

    def report(start, count):
        # Copy under the lock, then release it BEFORE any network call: never hold a lock while waiting.
        with lock:
            copies = led.copies[start:start + count].copy()
            ledger_lag = lag(led.offsets)
        seen = fetch_seen(args.trigger, start, count)
        tstats = fetch_json(f"{args.trigger}/stats") or {}
        r = reconcile(copies, seen, start)
        r.update(window={"start": start, "count": count}, ledger_lag=ledger_lag,
                 trigger_lag=lag(tstats.get("offsets", {})) if tstats else None,
                 duplicates_removed_by_trigger=tstats.get("duplicates"))
        r["settled"] = r["ledger_lag"] == 0 and r["trigger_lag"] == 0   # nothing in flight: numbers are final
        return r

    def background():
        """Every 30 s: reconcile everything the ledger has seen, for Grafana (lost after Kafka, dups)."""
        while True:
            time.sleep(30)
            try:
                with lock:
                    first, last = id_span(led.copies)
                if first is None:
                    continue
                r = report(first, last - first + 1)
                recon.update(r)
                for k in ("in_kafka_not_counted", "duplicated_ids_in_kafka", "extra_copies_in_kafka",
                          "counted_by_trigger", "ledger_lag"):
                    G_RECON.labels(k).set(r[k] or 0)
                G_RECON.labels("trigger_lag").set(r["trigger_lag"] or 0)
            except Exception as e:  # noqa: BLE001 (trigger down: try again next round)
                log(f"background reconcile skipped: {e}")

    class Handler(BaseHTTPRequestHandler):
        """GET /stats (lab) · /report?start=&count= (the ledger answer) · /metrics (Prometheus)."""

        def _send(self, code, body: bytes, ctype="application/json"):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass                           # the client hung up first (a probe or curl timing out): harmless

        def do_GET(self):
            u = urlsplit(self.path)
            q = parse_qs(u.query)
            if u.path == "/stats":
                with lock:
                    out = dict(led.c)
                out.update(in_kafka_not_counted=recon.get("in_kafka_not_counted"), pid=os.getpid())
                self._send(200, json.dumps(out).encode())
            elif u.path == "/report":
                start = int(q.get("start", ["0"])[0])
                count = int(q.get("count", [str(N_EVENTS - start)])[0])
                try:
                    self._send(200, json.dumps(report(start, count)).encode())
                except OSError as e:
                    self._send(502, json.dumps({"error": f"trigger unreachable: {e}"}).encode())
            elif u.path == "/metrics":
                with lock:
                    for k, v in led.c.items():
                        G_STATE.labels(k).set(v)
                self._send(200, generate_latest(), CONTENT_TYPE_LATEST)
            else:
                self._send(404, b'{"error":"not found"}')

        def log_message(self, *a):
            pass

    host, port = args.addr.rsplit(":", 1)
    threading.Thread(target=ThreadingHTTPServer((host, int(port)), Handler).serve_forever, daemon=True).start()
    threading.Thread(target=background, daemon=True).start()
    log(f"ledger on http://{args.addr} · topic {args.topic} · group {args.group} · trigger {args.trigger}")

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    saved_at, next_ckpt, next_hw = led.c["messages"], time.monotonic() + 5, 0.0

    def refresh_hw():
        """Ask the broker for each partition's high watermark. Called only from the main thread:
        librdkafka calls from the HTTP threads while consume() runs can block, and holding the lock
        meanwhile would freeze every endpoint (we hit exactly that deadlock)."""
        md = consumer.list_topics(args.topic, timeout=5).topics.get(args.topic)
        for p in (md.partitions if md else {}):
            _, h = consumer.get_watermark_offsets(TopicPartition(args.topic, p), timeout=5)
            hw[p] = h

    def checkpoint():
        nonlocal saved_at
        if led.c["messages"] == saved_at and args.checkpoint.exists():
            return
        with lock:
            led.save(args.checkpoint, args.topic)
            offs = [TopicPartition(args.topic, p, o) for p, o in led.offsets.items()]
            saved_at = led.c["messages"]
        if offs:
            try:
                consumer.commit(offsets=offs, asynchronous=False)
            except Exception as e:  # noqa: BLE001
                log(f"commit skipped: {e}")

    while not stop.is_set():
        msgs = consumer.consume(num_messages=10000, timeout=0.5)
        if msgs:
            with lock:
                o = led.apply(msgs)
            for k, v in o.items():
                M_MESSAGES.labels(k).inc(v)
        if time.monotonic() >= next_hw:
            try:
                refresh_hw()
            except Exception as e:  # noqa: BLE001
                log(f"high watermark refresh failed: {e}")
            next_hw = time.monotonic() + 2
        if time.monotonic() >= next_ckpt:
            checkpoint()
            next_ckpt = time.monotonic() + 5
    checkpoint()
    consumer.close()
    log(f"final: {led.c}")


def print_report(args):
    """Ask a running ledger for a report and print it as a readable table."""
    r = fetch_json(f"{args.url}/report?start={args.start}&count={args.count}")
    if r is None or "error" in r:
        sys.exit(f"no report from {args.url}: {r}")
    w = r["window"]
    rows = [
        ("expected (event_ids sent)", r["expected"], f"ids {w['start']:,} .. {w['start'] + w['count'] - 1:,}"),
        ("in Kafka (at least once)", r["in_kafka"], ""),
        ("LOST before Kafka", r["lost_before_kafka"], f"e.g. {r['sample_lost_before_kafka']}" if r["lost_before_kafka"] else ""),
        ("ids duplicated in Kafka", r["duplicated_ids_in_kafka"], f"{r['extra_copies_in_kafka']:,} extra copies"),
        ("counted by the trigger", r["counted_by_trigger"], ""),
        ("LOST after Kafka (not counted)", r["in_kafka_not_counted"], f"e.g. {r['sample_in_kafka_not_counted']}" if r["in_kafka_not_counted"] else ""),
        ("LOST end to end", r["lost_end_to_end"], ""),
        ("duplicates in the histogram", 0, f"by construction: {r['duplicates_removed_by_trigger']:,} removed by the trigger" if r["duplicates_removed_by_trigger"] is not None else ""),
    ]
    for name, v, note in rows:
        print(f"  {name:32s} {v:>14,}   {note}")
    if args.lake:
        for name, v, note in lake_book(args, w["start"], w["count"]):
            print(f"  {name:32s} {v:>14,}   {note}")
    print(f"  ledger lag {r['ledger_lag']:,} · trigger lag {r['trigger_lag']} · "
          + ("SETTLED: these numbers are final" if r["settled"] else "NOT settled: messages still in flight, numbers can still change"))


def lake_book(args, start: int, count: int) -> list:
    """The fourth book (steps 13-14): what was WRITTEN TO STORAGE. Reads the committed files from
    the catalog (never the bucket listing: orphans don't count) and only their event_id column.
    Run here in the report command, not in the ledger server: pyarrow + psycopg stay out of the
    ledger pod, whose memory we measured and fixed (incident 001).
    Every row in the lake is a selected pair, so a lake id must also be in the trigger's seen list."""
    import catalog as cataloglib   # imported here, only for --lake
    import lake as lakelib
    files = cataloglib.Catalog(args.catalog_dsn, args.catalog_table).files()
    lk = lakelib.Lake(args.s3_endpoint, "tier0", args.s3_prefix)
    ids = []
    for f in files:
        e = lk.read(f"tier0/{f['key']}", columns=["event_id"]).column("event_id").to_numpy()
        ids.append(e[(e >= start) & (e < start + count)])
    ids = np.concatenate(ids) if ids else np.empty(0, np.int64)
    uniq = np.unique(ids)
    with urlopen(f"{args.trigger}/seen?start={start}&count={count}", timeout=60) as r:
        seen = np.unpackbits(np.frombuffer(r.read(), dtype=np.uint8), count=count).astype(bool)
    not_counted = int(np.count_nonzero(~seen[uniq - start]))
    out = [("written to storage (lake rows)", len(ids), f"{len(files)} committed files, ids in this window"),
           ("ids written twice", len(ids) - len(uniq), "an orphan that was not overwritten would show here"),
           ("in storage, never counted", not_counted, "a lake row the trigger never counted: impossible unless broken")]
    st = fetch_json(f"{args.trigger}/lake")
    if st and start == 0 and count >= N_EVENTS:      # whole run: rows + pending must equal selected
        sel = st["rows"] + st["pending"] + st["missing"]
        out.append(("selected = in storage + pending", st["rows"] + st["pending"],
                    "OK" if st.get("check") else f"MISMATCH vs selected {sel:,}"))
    return out


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("serve")
    s.add_argument("--brokers", default="localhost:19092")
    s.add_argument("--topic", default="raw-events")
    s.add_argument("--group", default="ledger")
    s.add_argument("--trigger", default="http://localhost:8092", help="base URL of the trigger (for /seen, /stats)")
    s.add_argument("--checkpoint", type=Path, default=ROOT / "trigger" / "state" / "ledger.npz")
    s.add_argument("--addr", default="127.0.0.1:8093")
    s.add_argument("--fresh", action="store_true")
    r = sub.add_parser("report")
    r.add_argument("--url", default="http://localhost:8093")
    r.add_argument("--start", type=int, default=0)
    r.add_argument("--count", type=int, default=N_EVENTS)
    # Step 13-14: add the storage book (needs the catalog and MinIO; see `just ledger-k8s`)
    r.add_argument("--lake", action="store_true", help="also report what was written to storage")
    r.add_argument("--trigger", default="http://localhost:8092")
    r.add_argument("--catalog-dsn", default=os.environ.get("CATALOG_DSN", ""))
    r.add_argument("--catalog-table", default=os.environ.get("CATALOG_TABLE", "lake_files"))
    r.add_argument("--s3-endpoint", default=os.environ.get("S3_ENDPOINT", "http://localhost:9000"))
    r.add_argument("--s3-prefix", default=os.environ.get("S3_PREFIX", "dimuons"))
    args = ap.parse_args()
    serve(args) if args.cmd == "serve" else print_report(args)


if __name__ == "__main__":
    main()
