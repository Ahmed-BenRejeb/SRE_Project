"""Step 8: the live trigger. Reads raw-events from Redpanda and builds the dimuon spectrum live.

    raw-events ──► consume batch ──► parse, dedupe by event_id ──► 2 opposite-charge muons?
                                                                   └─► mass ──► histogram (RAM)
    every --checkpoint-every s:  histogram + dedupe bitmap + offsets ──► one file, atomically
    every --png-every s:         histogram ──► docs/img/dimuon_live.png

Recovery: the checkpoint file is the source of truth for offsets, not Kafka's committed offsets.
State and the offsets it covers are written together, in one atomic rename, so after a crash we
resume from a point where "what we counted" and "where we are in the log" agree. Committing to
Kafka afterwards only feeds the lag numbers in `rpk group describe` and the lab.

HTTP endpoints (one small server thread):  GET /stats (JSON, for the lab) · /histogram (JSON, the
live plot) · /plot.png · /metrics (Prometheus, step 12) · /seen?start=&count= (packed bitmap, ledger)

Usage:  uv run trigger.py [--fresh] [--brokers localhost:19092] [--topic raw-events]
"""

import argparse
import json
import os
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import numpy as np
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition
from prometheus_client import (CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, disable_created_metrics,
                               generate_latest)

from physics import BINS, MUON_MASS, pair_mass
from plotting import save_plot

ROOT = Path(__file__).resolve().parent.parent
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


class State:
    """Everything that must survive a restart, and must be saved *together*:
    the histogram, which event_ids it already contains, and the log offsets it covers."""

    def __init__(self, n_ids: int):
        self.counts = np.zeros(len(BINS) - 1, dtype=np.int64)
        self.seen = np.zeros(n_ids, dtype=bool)  # dedupe bitmap: 1 byte per id in RAM (61.5 MB)
        self.offsets: dict[int, int] = {}       # partition -> next offset to read
        # key order = display order in the lab card: primary (selected) first, then events, duplicates
        self.c = dict(selected=0, events=0, duplicates=0, bad=0, messages=0, out_of_range=0)

    def save(self, path: Path, topic: str) -> None:
        tmp = path.with_suffix(".tmp")
        parts = sorted(self.offsets)
        with open(tmp, "wb") as f:
            np.savez(f, counts=self.counts, seen=np.packbits(self.seen), n_ids=len(self.seen),
                     parts=np.array(parts, dtype=np.int64),
                     offs=np.array([self.offsets[p] for p in parts], dtype=np.int64),
                     counters=json.dumps(self.c), topic=topic)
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


def apply_batch(state: State, msgs) -> list:
    """Process one batch of Kafka messages: move the bookmarks, skip bad messages and duplicates,
    then compute all the pair masses of the batch at once (numpy, much faster than one by one)
    and add them to the histogram. Returns the sent_at_ns of every newly counted event
    (for the end-to-end latency metric)."""
    pairs, sent_times = [], []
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
    if pairs:
        p = np.array(pairs, dtype=np.float64).astype(np.float32)  # back to the exact float32 values
        mass = np.full(len(p), MUON_MASS, dtype=np.float32)
        m = pair_mass((p[:, 0], p[:, 1], p[:, 2], mass), (p[:, 3], p[:, 4], p[:, 5], mass))
        state.counts += np.histogram(m, bins=BINS)[0]
        c["selected"] += len(pairs)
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
    ap.add_argument("--addr", default="127.0.0.1:8092", help="host:port for GET /stats, /histogram, /plot.png")
    ap.add_argument("--fresh", action="store_true", help="delete the checkpoint and start from offset 0")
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
    info = dict(checkpoints=0, last_checkpoint_ns=0, checkpoint_ms=0.0, pngs=0)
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

    saved_at = state.c["messages"]  # nothing new since the last checkpoint -> skip writing it

    def checkpoint():
        """Save state + offsets atomically, THEN commit the offsets to Kafka (for lag display).
        `nonlocal saved_at`: assign to the variable of main(), not create a new local one."""
        nonlocal saved_at
        if state.c["messages"] == saved_at and args.checkpoint.exists():
            return
        t = time.perf_counter()
        with lock:
            state.save(args.checkpoint, args.topic)
            offs = [TopicPartition(args.topic, p, o) for p, o in state.offsets.items()]
            saved_at = state.c["messages"]
        info.update(checkpoints=info["checkpoints"] + 1, last_checkpoint_ns=time.time_ns(),
                    checkpoint_ms=round((time.perf_counter() - t) * 1000, 1))
        M_CKPT.observe(time.perf_counter() - t)
        G_CKPT_TS.set(time.time())
        if offs:
            try:   # after the checkpoint, never before: a committed offset must never be ahead of saved state
                consumer.commit(offsets=offs, asynchronous=False)
            except Exception as e:  # noqa: BLE001 (e.g. mid-rebalance) — harmless, we resume from the file
                log(f"commit skipped: {e}")

    def png():
        """Redraw docs/img/dimuon_live.png from a copy of the histogram (copied under the lock,
        drawn outside it, so drawing never blocks the consumer for long)."""
        with lock:
            counts = state.counts.copy()
            c = dict(state.c)
        if not counts.any():   # nothing to draw yet (a log axis can't show all-zero bins)
            return
        save_plot(counts, f"LIVE from Kafka · {c['events']:,} events · {c['selected']:,} opposite-charge pairs", args.png)
        info["pngs"] += 1

    next_ckpt = time.monotonic() + args.checkpoint_every
    next_png = time.monotonic()
    next_log, last_msgs = time.monotonic() + 5, state.c["messages"]
    while not stop.is_set():
        msgs = consumer.consume(num_messages=5000, timeout=0.5)
        if msgs:
            with lock:
                before = dict(state.c)
                sent_times = apply_batch(state, msgs)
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
    checkpoint()
    png()
    consumer.close()   # leave the group now, so a replacement gets the partitions without waiting ~45 s
    c = state.c
    log(f"final: messages={c['messages']:,} events={c['events']:,} pairs={c['selected']:,} "
        f"dup={c['duplicates']:,} bad={c['bad']:,} in_histogram={int(state.counts.sum()):,}")


if __name__ == "__main__":
    main()
