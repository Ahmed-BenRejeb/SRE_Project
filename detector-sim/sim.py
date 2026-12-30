"""detector-sim: replay CMS Open Data collisions as a live stream of v1 event messages.

stdout: one JSON event per line (data only, see docs/event-schema.md)
stderr: progress, once per second

Usage:
  uv run sim.py --rate 1000                 # 1000 events/s, forever until the file ends
  uv run sim.py --rate 0 --limit 100000     # as fast as possible, first 100k events
  uv run sim.py --start 5000 --limit 10     # replay event_ids 5000..5009
  uv run sim.py --rate 1000 --url http://localhost:8090/events   # POST to ingest instead
  uv run sim.py --fill 2000,24000,90,600 | d2 ...   # T01: 2k/s baseline, 24k/s for the last 90 s of every 10 min
"""

import argparse
import http.client
import sys
import time
from pathlib import Path

import awkward as ak
import numpy as np
import uproot
from urllib.parse import urlsplit

DATA = Path(__file__).resolve().parent.parent / "data" / "Run2012BC_DoubleMuParked_Muons.root"
DATASET = "cms2012bc_dimu"
SCHEMA_VERSION = 1
BRANCHES = ["Muon_pt", "Muon_eta", "Muon_phi", "Muon_charge"]


def encode_chunk(chunk, first_id):
    """Yield each event of a chunk as two JSON halves, around where sent_at_ns goes.

    Only cheap array work happens up front; each event's text is built when it is pulled,
    so the cost is spread evenly instead of stalling before the first event.
    str(np.float32) gives the shortest text that reads back to the exact same float32.
    """
    counts = ak.num(chunk.Muon_pt).to_numpy()            # muons per event
    starts = np.concatenate([[0], np.cumsum(counts)])     # where each event's muons begin
    pt, eta, phi, q = (ak.flatten(chunk[b]).to_numpy() for b in BRANCHES)
    prefix = f'{{"v":{SCHEMA_VERSION},"dataset":"{DATASET}","event_id":'
    # `yield` makes this a generator: it hands out one event at a time, only when the caller asks.
    for i in range(len(counts)):
        body = ",".join(
            f'{{"pt":{pt[j]},"eta":{eta[j]},"phi":{phi[j]},"charge":{q[j]}}}'
            for j in range(starts[i], starts[i + 1])
        )
        yield f"{prefix}{first_id + i},\"sent_at_ns\":", f',"muons":[{body}]}}\n'


class StdoutSink:
    """Writes each event as a line on stdout."""

    def __init__(self, paced):
        self.out = sys.stdout
        if paced:
            # Paced: flush every line, so an event is visible downstream the moment it is "sent".
            # Unpaced (--rate 0): keep the default 8 KB block buffer for throughput.
            self.out.reconfigure(line_buffering=True)

    def send(self, line):
        self.out.write(line)

    def stats(self):
        return ""

    def close(self):
        self.out.flush()


class HttpSink:
    """POSTs each event to ingest over one persistent (keep-alive) HTTP connection.

    Synchronous: the next event is not sent until the previous response arrives, so a slow
    ingest slows the sim down (backpressure), exactly like the pipe did.
    No retries: a failure is counted, never hidden. Retrying is T02's problem (duplicates).
    """

    def __init__(self, url):
        u = urlsplit(url)
        self.host, self.port, self.path = u.hostname, u.port or 80, u.path or "/"
        self.conn = None
        self.accepted = self.rejected = self.failed = 0

    def send(self, line):
        """POST one event and count the outcome: 202 accepted, 4xx rejected, anything else failed."""
        try:
            if self.conn is None:
                self.conn = http.client.HTTPConnection(self.host, self.port, timeout=5)
            self.conn.request("POST", self.path, body=line.encode(),
                              headers={"Content-Type": "application/json"})
            resp = self.conn.getresponse()
            resp.read()                    # drain the body, or keep-alive can't reuse the socket
            if resp.status == 202:
                self.accepted += 1
            elif 400 <= resp.status < 500:
                self.rejected += 1
            else:
                self.failed += 1
        except (OSError, http.client.HTTPException):
            self.failed += 1               # refused, reset, timeout: the event is NOT delivered
            if self.conn is not None:
                self.conn.close()
            self.conn = None               # reconnect on the next event

    def stats(self):
        return f" accepted={self.accepted:,} rejected={self.rejected:,} failed={self.failed:,}"

    def close(self):
        if self.conn is not None:
            self.conn.close()


def main():
    """Read the ROOT file chunk by chunk, turn each event into a v1 JSON message, and send it
    (stdout or HTTP) on schedule: event n leaves at t0 + n/rate. Progress goes to stderr."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=1000, help="events/s; 0 = as fast as possible")
    ap.add_argument("--start", type=int, default=0, help="first event_id (file entry)")
    ap.add_argument("--limit", type=int, default=None, help="number of events to send")
    ap.add_argument("--step", default="10 MB", help="chunk size read from the file")
    ap.add_argument("--url", default=None, help="POST each event here instead of printing it")
    # T01 (beam fill): an LHC fill is not a steady stream. Each PERIOD_S seconds: the baseline rate,
    # then BURST_S seconds at the burst rate. Overrides --rate.
    ap.add_argument("--fill", default=None, metavar="BASE,BURST,BURST_S,PERIOD_S",
                    help="e.g. 2000,24000,90,600: 2k/s, then 24k/s for the last 90 s of every 600 s")
    args = ap.parse_args()
    fill = None
    if args.fill:
        base, burst, burst_s, period_s = (float(x) for x in args.fill.split(","))
        fill = (base, burst, burst_s, period_s)
        args.rate = base        # nonzero: paced (and for the stdout buffering choice)

    def rate_at(t_s: float) -> float:
        """Events/s at t_s seconds after the first send."""
        if not fill:
            return args.rate
        base, burst, burst_s, period_s = fill
        return burst if (t_s % period_s) >= period_s - burst_s else base

    tree = uproot.open(DATA)["Events"]
    stop = tree.num_entries if args.limit is None else min(tree.num_entries, args.start + args.limit)
    sink = HttpSink(args.url) if args.url else StdoutSink(paced=args.rate > 0)
    interval_ns = int(1e9 / args.rate) if args.rate > 0 else 0
    due = 0                            # when the next event is due (fill mode: rate changes over time)

    sent = 0
    t0 = None                          # set at the first send, not at startup
    next_report = 0
    max_lag_ms = 0.0

    chunks = tree.iterate(BRANCHES, step_size=args.step, entry_start=args.start, entry_stop=stop,
                          report=True)
    try:
        for chunk, report in chunks:
            for head, tail in encode_chunk(chunk, report.tree_entry_start):
                if t0 is None:
                    t0 = time.monotonic_ns()   # schedule runs on the monotonic clock
                    next_report = t0 + 1_000_000_000
                    due = t0
                if interval_ns:
                    # Deadline pacing: event n is due at t0 + n*interval. Sleep until then.
                    # Errors don't accumulate, and if we fall behind we catch up instead of
                    # silently lowering the rate.
                    if fill:            # rate depends on time: the deadline accumulates
                        due += int(1e9 / rate_at((due - t0) / 1e9))
                    else:
                        due = t0 + sent * interval_ns
                    now = time.monotonic_ns()
                    if now < due:
                        time.sleep((due - now) / 1e9)
                    else:
                        max_lag_ms = max(max_lag_ms, (now - due) / 1e6)
                sink.send(f"{head}{time.time_ns()}{tail}")   # wall clock: crosses machines
                sent += 1

                now = time.monotonic_ns()
                if now >= next_report:
                    elapsed = (now - t0) / 1e9
                    phase = (" BURST" if rate_at(elapsed) > fill[0] else " base") if fill else ""
                    print(f"sent={sent:,} rate={sent / elapsed:,.0f}/s max_lag={max_lag_ms:.1f}ms{phase}"
                          f"{sink.stats()}", file=sys.stderr, flush=True)
                    next_report = now + 1_000_000_000
                    max_lag_ms = 0.0
        sink.close()
    except BrokenPipeError:            # e.g. piped into `head`; not an error
        sys.stderr.close()
        return
    except KeyboardInterrupt:
        pass
    elapsed = (time.monotonic_ns() - t0) / 1e9 if t0 else 0.0
    last = args.start + sent - 1
    print(f"done: sent={sent:,} event_id {args.start}..{last} in {elapsed:.1f}s "
          f"({sent / max(elapsed, 1e-9):,.0f}/s){sink.stats()}", file=sys.stderr, flush=True)


if __name__ == "__main__":
    main()
