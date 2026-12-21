"""detector-sim: replay CMS Open Data collisions as a live stream of v1 event messages.

stdout: one JSON event per line (data only, see docs/event-schema.md)
stderr: progress, once per second

Usage:
  uv run sim.py --rate 1000                 # 1000 events/s, forever until the file ends
  uv run sim.py --rate 0 --limit 100000     # as fast as possible, first 100k events
  uv run sim.py --start 5000 --limit 10     # replay event_ids 5000..5009
"""

import argparse
import sys
import time
from pathlib import Path

import awkward as ak
import numpy as np
import uproot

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
    for i in range(len(counts)):
        body = ",".join(
            f'{{"pt":{pt[j]},"eta":{eta[j]},"phi":{phi[j]},"charge":{q[j]}}}'
            for j in range(starts[i], starts[i + 1])
        )
        yield f"{prefix}{first_id + i},\"sent_at_ns\":", f',"muons":[{body}]}}\n'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=1000, help="events/s; 0 = as fast as possible")
    ap.add_argument("--start", type=int, default=0, help="first event_id (file entry)")
    ap.add_argument("--limit", type=int, default=None, help="number of events to send")
    ap.add_argument("--step", default="10 MB", help="chunk size read from the file")
    args = ap.parse_args()

    tree = uproot.open(DATA)["Events"]
    stop = tree.num_entries if args.limit is None else min(tree.num_entries, args.start + args.limit)
    out = sys.stdout
    if args.rate > 0:
        # Paced: flush every line, so an event is visible downstream the moment it is "sent".
        # Unpaced (--rate 0): keep the default 8 KB block buffer for throughput.
        out.reconfigure(line_buffering=True)
    interval_ns = int(1e9 / args.rate) if args.rate > 0 else 0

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
                if interval_ns:
                    # Deadline pacing: event n is due at t0 + n*interval. Sleep until then.
                    # Errors don't accumulate, and if we fall behind we catch up instead of
                    # silently lowering the rate.
                    due = t0 + sent * interval_ns
                    now = time.monotonic_ns()
                    if now < due:
                        time.sleep((due - now) / 1e9)
                    else:
                        max_lag_ms = max(max_lag_ms, (now - due) / 1e6)
                out.write(f"{head}{time.time_ns()}{tail}")   # wall clock: crosses machines
                sent += 1

                now = time.monotonic_ns()
                if now >= next_report:
                    elapsed = (now - t0) / 1e9
                    print(f"sent={sent:,} rate={sent / elapsed:,.0f}/s max_lag={max_lag_ms:.1f}ms",
                          file=sys.stderr, flush=True)
                    next_report = now + 1_000_000_000
                    max_lag_ms = 0.0
        out.flush()
    except BrokenPipeError:            # e.g. piped into `head`; not an error
        sys.stderr.close()
        return
    except KeyboardInterrupt:
        pass
    elapsed = (time.monotonic_ns() - t0) / 1e9 if t0 else 0.0
    last = args.start + sent - 1
    print(f"done: sent={sent:,} event_id {args.start}..{last} in {elapsed:.1f}s "
          f"({sent / max(elapsed, 1e-9):,.0f}/s)", file=sys.stderr, flush=True)


if __name__ == "__main__":
    main()
